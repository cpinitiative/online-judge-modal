import json
from pathlib import Path

import pytest

import judge


class TestGetOutputToGrade:
    def test_problem_without_file_io_is_graded_on_stdout(self):
        assert judge.get_output_to_grade(None, "42\n", None) == "42\n"

    def test_problem_without_file_io_ignores_an_output_file(self):
        assert judge.get_output_to_grade(None, "42\n", "stray file\n") == "42\n"

    def test_empty_file_io_name_means_no_file_io(self):
        assert judge.get_output_to_grade("", "42\n", "stray file\n") == "42\n"

    def test_file_io_problem_is_graded_on_the_output_file(self):
        assert judge.get_output_to_grade("cowdating", "noise\n", "42\n") == "42\n"

    def test_file_io_problem_does_not_fall_back_to_stdout_when_file_is_missing(self):
        assert judge.get_output_to_grade("cowdating", "42\n", None) is None

    def test_file_io_problem_does_not_fall_back_to_stdout_when_file_is_empty(self):
        assert judge.get_output_to_grade("cowdating", "42\n", "") == ""


class TestJudgeOne:
    """Runs judge_one with the Rust judge's response faked."""

    def verdict(self, tmp_path, monkeypatch, file_io_name, stdout, file_output):
        input_path = tmp_path / "1.in"
        input_path.write_text("1 2\n")
        output_path = tmp_path / "1.out"
        output_path.write_text("42\n")

        class FakeResponse:
            def json(self):
                return {
                    "stdout": stdout,
                    "file_output": file_output,
                    "stderr": "",
                    "verdict": "accepted",
                    "full_output_url": None,
                }

        monkeypatch.setattr(judge.requests, "post", lambda *a, **kw: FakeResponse())
        event = judge.judge_one.local(
            judge.JudgeOneParams(
                executable={},
                timeout_ms=1000,
                file_io_name=file_io_name,
                input_file_path=str(input_path),
                output_file_path=str(output_path),
                result_attrs={},
            )
        )
        assert event.startswith("event: execute\ndata: ")
        return json.loads(event.split("data: ", 1)[1])["verdict"]

    def test_stdout_problem_accepts_stdout(self, tmp_path, monkeypatch):
        assert self.verdict(tmp_path, monkeypatch, None, "42\n", None) == "accepted"

    def test_file_io_problem_accepts_the_output_file(self, tmp_path, monkeypatch):
        assert self.verdict(tmp_path, monkeypatch, "sum", "", "42\n") == "accepted"

    def test_file_io_problem_rejects_stdout_only(self, tmp_path, monkeypatch):
        # The correct answer went to stdout, but USACO would never see it.
        assert self.verdict(tmp_path, monkeypatch, "sum", "42\n", None) == "wrong_answer"

    def test_file_io_problem_rejects_an_empty_output_file(self, tmp_path, monkeypatch):
        assert self.verdict(tmp_path, monkeypatch, "sum", "42\n", "") == "wrong_answer"

    def test_file_io_problem_rejects_a_wrong_output_file(self, tmp_path, monkeypatch):
        assert self.verdict(tmp_path, monkeypatch, "sum", "42\n", "41\n") == "wrong_answer"


@pytest.fixture
def fake_data(monkeypatch):
    """A fake volume: usaco-84 (file I/O) and usaco-2000 (stdout only) in probgate."""
    monkeypatch.setattr(
        judge, "get_usaco_to_probgate_mapping", lambda: {"84": "PG1", "2000": "PG2"}
    )
    # shortname is set for every probgate problem, including ones that don't use file I/O.
    problems = {
        "PG1": {"time_limit_ms": 2000, "shortname": "ctiming", "tests": []},
        "PG2": {"time_limit_ms": 4000, "shortname": "boards", "tests": []},
    }
    monkeypatch.setattr(judge, "get_probgate_problem", lambda id: problems[id])
    monkeypatch.setattr(judge, "get_extra_index", lambda: {})
    monkeypatch.setattr(judge, "get_usaco_problems", lambda: {"84": {}, "2000": {}})


@pytest.mark.parametrize("problem_id", ["84", "usaco-84"])
def test_legacy_problem_uses_file_io(fake_data, problem_id):
    assert judge.resolve_problem(problem_id).file_io_name == "ctiming"


@pytest.mark.parametrize("problem_id", ["2000", "usaco-2000"])
def test_newer_problem_uses_stdout_only(fake_data, problem_id):
    assert judge.resolve_problem(problem_id).file_io_name is None


def test_extra_usaco_problem_keeps_its_file_io_name(fake_data, monkeypatch):
    monkeypatch.setattr(
        judge,
        "get_extra_index",
        lambda: {
            "usaco-85": {"num_tests": 1, "time_limit_ms": 2000, "file_io_name": "digits"},
            "usaco-2001": {"num_tests": 1, "time_limit_ms": 2000, "file_io_name": None},
        },
    )
    assert judge.resolve_problem("85").file_io_name == "digits"
    assert judge.resolve_problem("usaco-2001").file_io_name is None


def test_legacy_file_io_names_are_valid_file_names():
    # The Rust judge rejects names that aren't alphanumeric.
    names = json.loads(
        (Path(judge.__file__).parent / "legacy_file_io_names.json").read_text()
    )
    assert names
    for problem_id, name in names.items():
        assert problem_id.startswith("usaco-"), problem_id
        assert name.isascii() and name.isalnum(), (problem_id, name)
