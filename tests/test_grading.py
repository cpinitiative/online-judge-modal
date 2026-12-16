import json

import pytest
import requests

import judge


class TestOutputsMatch:
    @pytest.mark.parametrize(
        "actual, expected",
        [
            ("42", "42"),
            ("1 2 3\n4 5 6\n", "1 2 3\n4 5 6\n"),
            # Trailing newlines.
            ("42", "42\n"),
            ("42\n\n\n", "42\n"),
            # Leading and trailing blank lines.
            ("\n\n42\n", "42\n"),
            # Trailing whitespace on a line.
            ("1 2 3 \n4 5 6\n", "1 2 3\n4 5 6\n"),
            ("1 2 3\t\n4 5 6\n", "1 2 3\n4 5 6\n"),
            ("1 2 3\n4 5 6\n", "1 2 3   \n4 5 6  \n"),
            ("a  \nb \nc\n", "a\nb\nc"),
            # Windows line endings.
            ("1\r\n2\r\n", "1\n2\n"),
            ("1\n2\n", "1\r\n2\r\n"),
            # Both empty.
            ("", ""),
            ("  \n", ""),
        ],
    )
    def test_matches(self, actual, expected):
        assert judge.outputs_match(actual, expected)

    @pytest.mark.parametrize(
        "actual, expected",
        [
            ("41", "42"),
            ("", "42"),
            ("42", ""),
            # Different number of lines.
            ("1\n2\n", "1\n2\n3\n"),
            ("1\n2\n3\n", "1\n2\n"),
            # Whitespace inside a line matters.
            ("1  2", "1 2"),
            ("1 2", "12"),
            ("1\t2", "1 2"),
            # So do leading spaces on a line after the first.
            ("1\n 2", "1\n2"),
            # So do blank lines in the middle.
            ("1\n\n2", "1\n2"),
            # Line order matters.
            ("2\n1", "1\n2"),
            # Case matters.
            ("YES", "yes"),
        ],
    )
    def test_does_not_match(self, actual, expected):
        assert not judge.outputs_match(actual, expected)

    def test_trailing_whitespace_does_not_hide_a_wrong_answer(self):
        assert not judge.outputs_match("1 2 3 \n4 5 7 \n", "1 2 3\n4 5 6\n")

    def test_large_outputs(self):
        actual = "".join(f"{i} \n" for i in range(200_000))
        expected = "".join(f"{i}\n" for i in range(200_000))
        assert judge.outputs_match(actual, expected)
        assert not judge.outputs_match(actual + "x\n", expected)


class TestJudgeOne:
    """Runs judge_one with the Rust judge's response faked."""

    def run(self, tmp_path, monkeypatch, expected_output, response):
        input_path = tmp_path / "1.in"
        input_path.write_text("1 2\n")
        output_path = tmp_path / "1.out"
        output_path.write_text(expected_output)

        class FakeResponse:
            text = "not json"

            def json(self):
                if isinstance(response, Exception):
                    raise response
                return response

        monkeypatch.setattr(judge.requests, "post", lambda *a, **kw: FakeResponse())
        event = judge.judge_one.local(
            judge.JudgeOneParams(
                executable={},
                timeout_ms=1000,
                file_io_name=None,
                input_file_path=str(input_path),
                output_file_path=str(output_path),
                result_attrs={"test_case": 3, "total_test_cases": 10},
            )
        )
        assert event.startswith("event: execute\ndata: ")
        assert event.endswith("\n\n")
        return json.loads(event.split("data: ", 1)[1])

    def execute_result(self, stdout, verdict="accepted", **extra):
        return {
            "stdout": stdout,
            "file_output": None,
            "stderr": "",
            "verdict": verdict,
            "full_output_url": None,
            **extra,
        }

    def test_correct_output_is_accepted(self, tmp_path, monkeypatch):
        result = self.run(tmp_path, monkeypatch, "3\n", self.execute_result("3\n"))
        assert result["verdict"] == "accepted"

    def test_trailing_whitespace_is_accepted(self, tmp_path, monkeypatch):
        result = self.run(tmp_path, monkeypatch, "1 2\n3 4\n", self.execute_result("1 2 \n3 4\t\n\n"))
        assert result["verdict"] == "accepted"

    def test_wrong_output_is_wrong_answer(self, tmp_path, monkeypatch):
        result = self.run(tmp_path, monkeypatch, "3\n", self.execute_result("4\n"))
        assert result["verdict"] == "wrong_answer"

    def test_result_attrs_are_included(self, tmp_path, monkeypatch):
        result = self.run(tmp_path, monkeypatch, "3\n", self.execute_result("3\n"))
        assert result["test_case"] == 3
        assert result["total_test_cases"] == 10

    @pytest.mark.parametrize("verdict", ["time_limit_exceeded", "runtime_error"])
    def test_other_verdicts_are_not_graded(self, tmp_path, monkeypatch, verdict):
        # Even if the output happens to match, a crash or timeout is still a crash or timeout.
        result = self.run(tmp_path, monkeypatch, "3\n", self.execute_result("3\n", verdict))
        assert result["verdict"] == verdict

    def test_stdout_and_stderr_are_cut_to_10000_characters(self, tmp_path, monkeypatch):
        response = self.execute_result("3\n" + "x" * 20_000, stderr="e" * 20_000)
        result = self.run(tmp_path, monkeypatch, "3\n", response)
        assert len(result["stdout"]) == 10_000
        assert len(result["stderr"]) == 10_000

    def test_internal_error_from_non_json_response(self, tmp_path, monkeypatch):
        error = requests.JSONDecodeError("Expecting value", "not json", 0)
        result = self.run(tmp_path, monkeypatch, "3\n", error)
        assert result["internal_error"] == "not json"
        assert "verdict" not in result
        assert result["test_case"] == 3
