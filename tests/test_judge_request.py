import pytest
from fastapi.testclient import TestClient

import judge

client = TestClient(judge.web_app)

VALID_REQUEST = {
    "problem_id": "1251",
    "source_code": "int main() {}",
    "compiler_options": "-O2",
    "language": "cpp",
}


def post_judge(body=None, **kwargs):
    return client.post("/judge", json=body, **kwargs)


def test_missing_source_code_names_the_field():
    # The report in issue #7.
    body = {k: v for k, v in VALID_REQUEST.items() if k != "source_code"}
    response = post_judge(body)
    assert response.status_code == 422
    detail = response.json()["detail"]
    assert isinstance(detail, str)
    assert detail.startswith("Invalid request: missing required field 'source_code'.")
    assert "problem_id, source_code and compiler_options" in detail


def test_every_missing_field_is_listed():
    detail = post_judge({}).json()["detail"]
    for field in ["problem_id", "source_code", "compiler_options", "language"]:
        assert f"missing required field '{field}'" in detail


def test_unknown_language_lists_the_valid_ones():
    response = post_judge({**VALID_REQUEST, "language": "rust"})
    assert response.status_code == 422
    detail = response.json()["detail"]
    assert "'language'" in detail
    assert "'cpp', 'java21' or 'py12'" in detail


def test_wrong_field_type_names_the_field():
    response = post_judge({**VALID_REQUEST, "problem_id": 1251})
    assert response.status_code == 422
    assert "'problem_id'" in response.json()["detail"]


def test_body_that_is_not_json():
    response = client.post(
        "/judge", content="not json", headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 422
    assert "isn't valid JSON" in response.json()["detail"]


def test_body_that_is_not_an_object():
    response = post_judge(["problem_id"])
    assert response.status_code == 422
    assert "must be a JSON object" in response.json()["detail"]


def test_machine_readable_errors_dont_echo_the_submitted_code():
    code = "int main() { /* SECRET MARKER */ }"
    response = post_judge({**VALID_REQUEST, "source_code": code, "language": "nope"})
    assert response.status_code == 422
    assert "SECRET MARKER" not in response.text
    errors = response.json()["errors"]
    assert [error["loc"] for error in errors] == [["body", "language"]]
    assert errors[0]["type"] == "literal_error"


@pytest.mark.parametrize("language", ["cpp", "java21", "py12"])
def test_valid_requests_get_past_validation(monkeypatch, language):
    monkeypatch.setattr(judge, "get_usaco_problems", lambda: {})
    response = post_judge({**VALID_REQUEST, "language": language})
    # Validation passed, so this is the usual error for a problem we don't know.
    assert response.status_code == 404
    assert response.json() == {"detail": "Problem not found"}


def test_root_still_works():
    assert client.get("/").text == "Judge OK"
