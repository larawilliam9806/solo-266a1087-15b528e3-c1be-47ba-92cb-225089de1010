from __future__ import annotations

import pytest

from app import create_app


@pytest.fixture()
def client(tmp_path):
    app = create_app(tmp_path / "logs")
    app.config.update(TESTING=True)
    with app.test_client() as test_client:
        yield test_client


def test_health_and_page(client):
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.get_json()["ok"] is True

    page = client.get("/")
    assert page.status_code == 200
    html = page.get_data(as_text=True)
    assert "轮转本地文件" in html
    assert "指定代号追加一行" in html
    assert "关闭旧写端" in html
    assert "凭游标续读" in html
    assert "每次最多读 <strong>100 行</strong>" in html


def test_json_api_full_rotation_flow(client):
    append = client.post(
        "/api/append",
        json={"file": "api.log", "codename": "alpha", "message": "one"},
    )
    assert append.status_code == 201
    assert append.get_json()["generation_id"] == "g1"

    rotate = client.post("/api/rotate", json={"file": "api.log"})
    assert rotate.status_code == 200
    assert rotate.get_json()["new_generation_id"] == "g2"

    new_append = client.post(
        "/api/append",
        json={"file": "api.log", "codename": "beta", "message": "new"},
    )
    assert new_append.get_json()["generation_id"] == "g2"

    old_append = client.post(
        "/api/append",
        json={"file": "api.log", "codename": "alpha", "target": "old", "message": "old"},
    )
    assert old_append.status_code == 201
    assert old_append.get_json()["generation_id"] == "g1"

    read = client.get("/api/read?file=api.log&limit=100")
    data = read.get_json()
    assert data["ok"] is True
    assert data["generation_id"] == "g1"
    assert len(data["lines"]) == 2
    assert data["waiting_for_close"] is True

    blocked = client.post("/api/rotate", json={"file": "api.log"})
    assert blocked.status_code == 409
    assert blocked.get_json()["code"] == "OLD_WRITER_OPEN"

    close = client.post("/api/close-old-writer", json={"file": "api.log"})
    assert close.status_code == 200
    assert close.get_json()["changed"] is True

    closed_append = client.post(
        "/api/append",
        json={"file": "api.log", "codename": "alpha", "target": "old"},
    )
    assert closed_append.status_code == 409
    assert closed_append.get_json()["code"] == "GENERATION_WRITER_CLOSED"

    crossed = client.get(f"/api/read?file=api.log&cursor={data['next_cursor']}")
    crossed_data = crossed.get_json()
    assert crossed_data["crossed"] is True
    assert crossed_data["generation_id"] == "g2"
    assert any("new" in line for line in crossed_data["lines"])


def test_form_endpoints_redirect(client):
    response = client.post("/append", data={"codename": "form-code"})
    assert response.status_code == 302
    location = response.headers["Location"]
    assert location.startswith("/?")
    assert "file=app.log" in location
    assert "notice=append" in location

    state = client.get("/api/state?file=app.log").get_json()
    assert state["generations"][-1]["last_codename"] == "form-code"


def test_limit_over_100_is_clamped_by_api(client):
    for index in range(120):
        response = client.post("/api/append", json={"line": f"n{index}"})
        assert response.status_code == 201

    read = client.get("/api/read?limit=999")
    data = read.get_json()
    assert data["limit"] == 100
    assert len(data["lines"]) == 100
    assert data["limit_clamped"] is True


def _prepare_previous(client, name="gz.log"):
    for index in range(40):
        client.post(
            "/api/append",
            json={"file": name, "line": f"old-{index:03d} " + "z" * 48},
        )
    client.post("/api/rotate", json={"file": name})
    client.post("/api/append", json={"file": name, "line": "current-line"})
    close = client.post("/api/close-old-writer", json={"file": name})
    assert close.status_code == 200


def test_compress_endpoint_full_flow_and_cursor_continues(client, tmp_path):
    _prepare_previous(client)

    before = client.get("/api/read?file=gz.log&limit=10").get_json()
    assert before["generation_id"] == "g1"
    cursor = before["next_cursor"]

    accepted = client.post("/api/compress-previous", json={"file": "gz.log"})
    assert accepted.status_code == 202
    body = accepted.get_json()
    assert body["accepted"] is True
    assert body["status"] in ("running", "completed")

    # Poll state until the background job settles.
    state = None
    for _ in range(50):
        state = client.get("/api/state?file=gz.log").get_json()
        if not state["compression_running"]:
            break
    assert state["compression_job"]["status"] == "completed"
    assert state["compression_job"]["compressed_size"] < state["compression_job"]["original_size"]

    gz_file = tmp_path / "logs" / "gz.log.1.gz"
    plain_file = tmp_path / "logs" / "gz.log.1"
    assert gz_file.exists()
    assert not plain_file.exists()

    previous_gen = next(g for g in state["generations"] if g["role"] == "previous")
    assert previous_gen["compressed"] is True
    assert previous_gen["file"] == "gz.log.1.gz"

    # The pre-compression cursor continues over the gzip with same line numbers.
    continued = client.get(f"/api/read?file=gz.log&cursor={cursor}&limit=100").get_json()
    assert continued["file"] == "gz.log.1.gz"
    assert continued["lines"][0].startswith("old-010")
    assert [item["number"] for item in continued["items"]][0] == 11

    # EOF of the closed compressed previous crosses into the current generation.
    crossed = client.get(
        f"/api/read?file=gz.log&cursor={continued['next_cursor']}&limit=100"
    ).get_json()
    assert crossed["crossed"] is True
    assert crossed["generation_id"] == "g2"
    assert crossed["lines"] == ["current-line"]


def test_compress_rejected_while_old_writer_open(client):
    client.post("/api/append", json={"file": "blocked.log", "line": "old data " * 10})
    client.post("/api/rotate", json={"file": "blocked.log"})
    # Old writer stays open.
    response = client.post("/api/compress-previous", json={"file": "blocked.log"})
    assert response.status_code == 409
    assert response.get_json()["code"] == "OLD_WRITER_OPEN"


def test_compress_alias_and_named_routes(client):
    # Every registered alias starts a background job on a fresh prepared log.
    for path in (
        "/api/gzip",
        "/gzip",
        "/api/compress",
        "/api/logs/compress-previous",
    ):
        name = f"alias-{path.strip('/').replace('/', '-')}.log"
        _prepare_previous(client, name=name)
        response = client.post(path, json={"file": name})
        assert response.status_code == 202, (path, response.get_json())
        assert response.get_json()["status"] in ("running", "completed")

    # The named route requires an existing previous generation.
    named = client.post("/api/logs/named.log/compress-previous", json={})
    assert named.status_code == 409
    assert named.get_json()["code"] == "NO_PREVIOUS_GENERATION"

    # Form endpoint redirects rather than returning JSON.
    _prepare_previous(client, name="form.log")
    form = client.post("/compress-previous", data={"file": "form.log"})
    assert form.status_code == 302
    assert "notice=compress-started" in form.headers["Location"]


def test_page_advertises_compression_controls(client):
    page = client.get("/")
    assert page.status_code == 200
    html = page.get_data(as_text=True)
    assert "压缩上一代为 gzip" in html
    assert "流式压成 gzip" in html
    assert "存储" in html
