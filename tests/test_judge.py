import os

import httpx2
import pytest

import judge
import problems
from conftest import write_zip

SUM = [("1 2\n", "3\n"), ("3 4\n", "7\n"), ("5 6\n", "11\n")]


def add(input):
    return str(sum(map(int, input.split()))) + "\n"


def verdicts(results):
    return [result["verdict"] for result in results]


def test_events(fake_judge):
    fake_judge.add("1251", SUM)
    events = fake_judge.submit("1251", add)
    assert events[0] == ("compile", {"exit_code": 0})
    assert [event for event, _ in events[1:]] == ["execute"] * 3
    assert sorted(result["test_case"] for _, result in events[1:]) == [0, 1, 2]
    for _, result in events[1:]:
        assert result["verdict"] == "accepted"
        assert result["total_test_cases"] == 3
        assert "message" not in result


@pytest.mark.parametrize("problem_id", [1251, "1251", "usaco-1251", "cses-1068"])
def test_problem_ids(fake_judge, problem_id):
    fake_judge.add("1251", SUM)
    write_zip(fake_judge.data / "cses" / "1068.zip", SUM)
    assert verdicts(fake_judge.results(problem_id, add)) == ["accepted"] * 3


def test_wrong_answer_says_why(fake_judge):
    fake_judge.add("1", SUM)
    results = fake_judge.results("1", lambda input: "7\n")
    assert verdicts(results) == ["wrong_answer", "accepted", "wrong_answer"]
    assert results[0]["message"] == "Line 1 should be '3', not '7'."


@pytest.mark.parametrize("verdict", ["time_limit_exceeded", "runtime_error"])
def test_output_does_not_matter_after_a_crash_or_timeout(fake_judge, verdict):
    fake_judge.add("1", SUM)
    # It's right for the first test and wrong for the others
    results = fake_judge.results("1", lambda input: {"stdout": "3\n", "verdict": verdict})
    assert verdicts(results) == [verdict] * 3


def test_compile_error(fake_judge):
    fake_judge.add("1", SUM)
    output = {"exit_code": 256, "stderr": "error: expected ';'\n"}
    fake_judge.compile = lambda body: httpx2.Response(200, json={"executable": None, "compile_output": output})
    assert fake_judge.submit("1") == [("compile", output)]


def test_failing_compiler(fake_judge):
    fake_judge.add("1", SUM)
    fake_judge.compile = lambda body: httpx2.Response(502, text="Internal\nServer Error")
    [(event, message)] = fake_judge.submit("1")
    assert event == "error"
    assert "502" in message and "Server Error" in message


def test_failing_run_does_not_affect_the_others(fake_judge):
    fake_judge.add("1", SUM)
    results = fake_judge.results("1", lambda input: httpx2.Response(502, text="Oh") if "3" in input else add(input))
    assert "502" in results[1]["internal_error"] and "verdict" not in results[1]
    assert results[1]["message"] == "Something went wrong in the judge. Please try again."
    assert results[1]["test_case"] == 1 and results[1]["total_test_cases"] == 3
    assert results[0]["verdict"] == results[2]["verdict"] == "accepted"


def test_dead_checker_process_is_replaced(fake_judge):
    fake_judge.add("1", SUM)
    judge.checks.submit(os._exit, 1).exception()  # waits until the process is dead
    assert sum("internal_error" in result for result in fake_judge.results("1", add)) == 1
    assert verdicts(fake_judge.results("1", add)) == ["accepted"] * 3


def test_long_outputs_are_cut(fake_judge):
    fake_judge.add("1", [("", "x" * 20_000)])
    [result] = fake_judge.results("1", lambda input: {"stdout": "x" * 20_000, "stderr": "y" * 20_000})
    assert result["verdict"] == "accepted"
    assert result["stdout"] == "x" * 10_000
    assert result["stderr"] == "y" * 10_000
    assert result["file_output"] is None


@pytest.mark.parametrize("lines, sent_as", [(500_000, "stdin"), (900_000, "stdin_id")])
def test_large_input_is_uploaded(fake_judge, lines, sent_as):
    fake_judge.add("1", [("7\n" * lines, "yes")])
    [result] = fake_judge.results("1", lambda input: "yes" if input == "7\n" * lines else "no")
    assert result["verdict"] == "accepted"
    [options] = fake_judge.executions
    assert options.keys() == {"timeout_ms", "file_io_name", sent_as}


@pytest.mark.parametrize("length, verdict", [(6_000_000, "accepted"), (40_000_000, "wrong_answer")])
def test_large_output_is_downloaded_unless_it_is_huge(fake_judge, length, verdict):
    fake_judge.add("1", [("", "x" * 6_000_000)])
    cut = {"stdout": "x" * 5_000_000 + "\n[Truncated]", "full_output_url": "https://s3/full.json"}
    fake_judge.full_output = {
        "stdout": "x" * 6_000_000 + " " * (length - 6_000_000),
        "file_output": None,
        "stderr": "",
        "verdict": "accepted",
    }
    [result] = fake_judge.results("1", lambda input: cut)
    assert result["verdict"] == verdict
    assert result["stdout"] == "x" * 10_000


@pytest.mark.parametrize(
    "limit, language, timeout_ms",
    [
        ({}, "cpp", 2000),
        ({}, "java21", 4000),
        ({}, "py12", 4000),
        ({"timeLimitMs": 3000}, "cpp", 3000),
        ({"timeLimitMs": 3000}, "py12", 6000),
        # The executor rounds down to whole seconds
        ({"timeLimitMs": 2500}, "cpp", 3000),
        ({"timeLimitMs": 2500}, "java21", 5000),
    ],
)
def test_time_limits(fake_judge, limit, language, timeout_ms):
    fake_judge.add("1", [("1 2", "3")], **limit)
    fake_judge.results("1", add, language=language)
    assert fake_judge.executions == [{"timeout_ms": timeout_ms, "file_io_name": None, "stdin": "1 2"}]


@pytest.mark.parametrize(
    "number, language, timeout_ms",
    [
        ("1327", "cpp", 2000),
        ("1327", "java21", 4000),
        ("1327", "py12", 15_000),
        ("1430", "cpp", 6000),
        ("1430", "java21", 12_000),
    ],
)
def test_longer_time_limits(fake_judge, number, language, timeout_ms):
    fake_judge.add(number, [("1 2", "3")])
    fake_judge.results(number, add, language=language)
    assert fake_judge.executions[0]["timeout_ms"] == timeout_ms


@pytest.mark.parametrize("language", ["cpp", "java21", "py12"])
def test_time_limit_of_cses(fake_judge, language):
    fake_judge.add("1")
    write_zip(fake_judge.data / "cses" / "1068.zip", SUM)
    fake_judge.results("cses-1068", add, language=language)
    assert fake_judge.executions[0]["timeout_ms"] == 2000


@pytest.mark.parametrize("language, command", [("cpp", "./program"), ("java21", "java -Xss64m Main")])
def test_java_gets_a_bigger_stack(fake_judge, language, command):
    fake_judge.add("1", SUM)
    fake_judge.results("1", add, language=language)
    assert fake_judge.run_command == command


def test_tests_are_in_numeric_order(fake_judge):
    fake_judge.add("1", [(str(i), str(i)) for i in range(1, 13)])
    results = fake_judge.results("1", lambda input: input)
    assert [result["stdout"] for result in results] == [str(i) for i in range(1, 13)]


def test_names_in_old_zips(fake_judge):
    fake_judge.add("1", SUM)
    write_zip(fake_judge.data / "usaco" / "1.zip", SUM, "I.{}", "O.{}")
    assert verdicts(fake_judge.results("1", add)) == ["accepted"] * 3


class TestFileProblems:
    """Problems from before December 2020: programs read cowdating.in and write cowdating.out."""

    @pytest.fixture(autouse=True)
    def problem(self, fake_judge):
        fake_judge.add("1", [("1 2", "3")], input="cowdating.in")

    def test_only_the_file_counts(self, fake_judge):
        [result] = fake_judge.results("1", lambda input: {"file_output": "3\n", "stdout": "debugging"})
        assert result["verdict"] == "accepted"
        assert fake_judge.executions[0]["file_io_name"] == "cowdating"

    @pytest.mark.parametrize("file_output", [None, ""])
    def test_right_answer_on_stdout(self, fake_judge, file_output):
        [result] = fake_judge.results("1", lambda input: {"file_output": file_output, "stdout": "3\n"})
        assert result["verdict"] == "wrong_answer"
        assert "cowdating.out" in result["message"]

    def test_wrong_file(self, fake_judge):
        [result] = fake_judge.results("1", lambda input: {"file_output": "4\n", "stdout": "3\n"})
        assert result["verdict"] == "wrong_answer"

    @pytest.mark.parametrize(
        "file_output, stdout, verdict",
        [
            (None, "3\n", "accepted"),
            (None, "4\n", "wrong_answer"),
            ("3\n", "debugging", "accepted"),
            ("4\n", "3\n", "wrong_answer"),
            ("", "3\n", "wrong_answer"),
        ],
    )
    def test_allow_stdout(self, fake_judge, file_output, stdout, verdict):
        output = {"file_output": file_output, "stdout": stdout}
        [result] = fake_judge.results("1", lambda input: output, allow_stdout=True)
        assert result["verdict"] == verdict
        # The program can read either
        [options] = fake_judge.executions
        assert options["file_io_name"] == "cowdating" and options["stdin"] == "1 2"


@pytest.mark.parametrize("allow_stdout", [False, True])
def test_stdout_problems_ignore_files(fake_judge, allow_stdout):
    fake_judge.add("1", [("1 2", "3")])
    [result] = fake_judge.results("1", lambda input: {"file_output": "3", "stdout": "4"}, allow_stdout=allow_stdout)
    assert result["verdict"] == "wrong_answer"


VALID_REQUEST = {"problem_id": "1", "source_code": "int main() {}", "compiler_options": "", "language": "cpp"}


def error(fake_judge, status_code, **request):
    response = fake_judge.client.post("/judge", **request)
    assert response.status_code == status_code
    assert response.json().keys() == {"detail"}
    return response.json()["detail"]


def test_unknown_problem(fake_judge):
    fake_judge.add("1", SUM)
    for problem_id in [2, "usaco-2", "cses-2", "1068", "ac-abc100a", ""]:
        assert error(fake_judge, 404, json={**VALID_REQUEST, "problem_id": problem_id}) == "Problem not found"


def test_problem_without_test_data(fake_judge):
    fake_judge.add("1")
    fake_judge.add("2", testData="not_downloaded_yet.zip")
    for problem_id in ["1", "2"]:
        message = error(fake_judge, 404, json={**VALID_REQUEST, "problem_id": problem_id})
        assert message == "We don't have test data for this problem yet."


def test_new_tests_are_used_at_once(fake_judge, monkeypatch):
    monkeypatch.setattr(problems.volume, "reload", lambda: fake_judge.add("1", SUM))
    assert verdicts(fake_judge.results("1", add)) == ["accepted"] * 3


def test_problems_that_can_not_be_judged(fake_judge):
    fake_judge.add("552", SUM)
    fake_judge.add("841", SUM)
    for problem_id, reason in [(552, "interactive"), (841, "only a function")]:
        assert reason in error(fake_judge, 404, json={**VALID_REQUEST, "problem_id": problem_id})
    assert fake_judge.client.get("/problems-with-test-data.json").json() == []


@pytest.mark.parametrize("field", VALID_REQUEST)
def test_missing_field(fake_judge, field):
    request = {key: value for key, value in VALID_REQUEST.items() if key != field}
    assert error(fake_judge, 422, json=request) == f"Invalid request: {field}: Field required"


def test_unknown_language(fake_judge):
    message = error(fake_judge, 422, json={**VALID_REQUEST, "language": "rust"})
    assert message == "Invalid request: language: Input should be 'cpp', 'java21' or 'py12'"


def test_request_that_is_not_an_object(fake_judge):
    assert "valid dictionary or object" in error(fake_judge, 422, json=["1"])
    assert "JSON decode error" in error(
        fake_judge, 422, content="not json", headers={"Content-Type": "application/json"}
    )


def test_problems_with_test_data(fake_judge):
    fake_judge.add("1")
    fake_judge.add("2", SUM)
    fake_judge.add("3", testData="not_downloaded_yet.zip")
    write_zip(fake_judge.data / "cses" / "1068.zip", SUM)
    assert fake_judge.client.get("/problems-with-test-data.json").json() == ["usaco-2", "cses-1068"]


@pytest.mark.parametrize(
    "problem_id, compared_by",
    [("1251", "lines"), ("1597", "checker"), ("cses-1068", "words"), ("cses-1092", "checker")],
)
def test_show_test(fake_judge, problem_id, compared_by):
    fake_judge.add("1251", SUM)
    fake_judge.add("1597", SUM)
    for number in ["1068", "1092"]:
        write_zip(fake_judge.data / "cses" / f"{number}.zip", SUM)
    response = fake_judge.client.get(f"/tests/{problem_id}/2")
    assert response.json() == {
        "input": {"text": "3 4\n", "length": 4},
        "answer": {"text": "7\n", "length": 2},
        "compared_by": compared_by,
    }
    assert "max-age" in response.headers["Cache-Control"]


@pytest.mark.parametrize("query, shown", [("", 10_000), ("?full=true", 30_000)])
def test_show_long_test(fake_judge, query, shown):
    input, answer = "1\n" * 15_000, "x" * 30_000
    fake_judge.add("1", [(input, answer)])
    test = fake_judge.client.get(f"/tests/1/1{query}").json()
    assert test["input"] == {"text": input[:shown], "length": 30_000}
    assert test["answer"] == {"text": answer[:shown], "length": 30_000}


@pytest.mark.parametrize(
    "path, status_code, message",
    [
        ("1/0", 404, "This problem has tests 1 to 3."),
        ("1/4", 404, "This problem has tests 1 to 3."),
        ("1/x", 422, "Invalid request: number: Input should be a valid integer"),
        ("2/1", 404, "Problem not found"),
        ("552/1", 404, "We can't judge interactive problems."),
        ("3/1", 500, "BadZipFile"),
        ("4/1", 500, "1.out"),  # the answer is missing
    ],
)
def test_test_that_can_not_be_shown(fake_judge, path, status_code, message):
    for number in ["1", "3", "4", "552"]:
        fake_judge.add(number, SUM)
    (fake_judge.data / "usaco" / "3.zip").write_text("not a zip")
    write_zip(fake_judge.data / "usaco" / "4.zip", SUM, answer_name="{}.txt")
    response = fake_judge.client.get(f"/tests/{path}", headers={"Origin": "https://ide.usaco.guide"})
    assert response.status_code == status_code and message in response.json()["detail"]
    assert response.headers["Access-Control-Allow-Origin"] == "*"
    assert "Cache-Control" not in response.headers


def test_root(fake_judge):
    assert fake_judge.client.get("/").text == "Judge OK"


def test_other_websites_may_use_the_judge(fake_judge):
    headers = {"Origin": "https://ide.usaco.guide", "Access-Control-Request-Method": "POST"}
    response = fake_judge.client.options("/judge", headers=headers | {"Access-Control-Request-Headers": "content-type"})
    assert response.status_code == 200
    assert response.headers["Access-Control-Allow-Origin"] == "*"


def test_other_websites_see_why_the_judge_fails(fake_judge):
    fake_judge.add("1", SUM)
    (fake_judge.data / "usaco" / "1.zip").write_text("not a zip")
    response = fake_judge.client.post("/judge", json=VALID_REQUEST, headers={"Origin": "https://ide.usaco.guide"})
    assert response.status_code == 500 and "BadZipFile" in response.json()["detail"]
    assert response.headers["Access-Control-Allow-Origin"] == "*"
