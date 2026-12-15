"""HTTP validation tests for lossless positive batch IDs."""

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.mark.parametrize("invalid_id", ["abc", "0", "-1", "01", "1.5", "+1", "1e3", "1２"])
def test_invalid_batch_ids_return_422(invalid_id: str) -> None:
    client = TestClient(create_app())

    post_response = client.post(
        "/api/v1/batch-pushes",
        data={"template_id": invalid_id},
        files={"file": ("users.xlsx", b"test")},
    )
    get_response = client.get(f"/api/v1/batch-pushes/{invalid_id}")

    assert post_response.status_code == 422
    assert any(error["loc"] == ["body", "template_id"] for error in post_response.json()["detail"])
    assert get_response.status_code == 422
    assert any(error["loc"] == ["path", "task_id"] for error in get_response.json()["detail"])
