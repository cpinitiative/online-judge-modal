import pytest

from checkers import CHECKERS, WrongAnswer, check, checker

LONG = "\n".join(map(str, range(200_000)))


def compare(output, answer):
    """Problems without a checker have only one right output."""
    return check("usaco-1", "", output, answer)


@pytest.mark.parametrize(
    "output, answer",
    [
        ("42\n", "42\n"),
        ("42", "42\n"),
        ("42\n\n\n", "42\n"),
        ("\n42\n", "42\n"),
        ("1 2 3 \n4 5 6\t\n", "1 2 3\n4 5 6\n"),
        ("1\r\n2\r\n", "1\n2\n"),
        ("", ""),
        ("  \n", ""),
        (LONG, LONG + "\n"),
    ],
)
def test_same(output, answer):
    assert compare(output, answer) is None
    assert compare(answer, output) is None


@pytest.mark.parametrize(
    "output, answer",
    [
        ("41", "42"),
        ("", "42"),
        ("42", ""),
        ("1\n2", "1\n2\n3"),
        ("1  2", "1 2"),
        ("1 2", "12"),
        ("1\t2", "1 2"),
        ("1\n2", "1 2"),
        ("1\n 2", "1\n2"),
        ("1\n\n2", "1\n2"),
        ("2\n1", "1\n2"),
        ("yes", "YES"),
        ("1 2 3 \n4 5 7 \n", "1 2 3\n4 5 6\n"),
        (LONG + "0", LONG),
    ],
)
def test_different(output, answer):
    assert compare(output, answer)
    assert compare(answer, output)


def test_messages_of_the_comparison():
    assert compare("1\n3\n", "1\n2\n") == "Line 2 should be '2', not '3'."
    assert compare("1\n", "1\n2\n") == "There should be 2 line(s), not 1."
    assert compare("1 " * 100, "2 " * 100) == "Line 1 is wrong."


def test_line_breaks_do_not_matter_for_cses():
    assert check("cses-1", "", "1\n2\n\n3", "1 2 3\n") is None
    assert check("cses-1", "", "1\n2\n4", "1 2 3\n") == "Word 3 should be '3', not '4'."
    assert check("cses-1", "", "1 2", "1 2 3\n") == "There should be 3 word(s), not 2."


@pytest.fixture(autouse=True)
def sum_problem(monkeypatch):
    """A problem with several right outputs: n numbers from 1 to 9 with a given sum."""
    monkeypatch.setattr("checkers.CHECKERS", dict(CHECKERS))

    @checker("usaco-0", "cses-0")
    def numbers_with_sum(input, output, answer):
        n, total = input.ints(2)
        if answer.word() == "impossible":
            if output.word() != "impossible":
                raise WrongAnswer("It's impossible.")
        elif sum(output.ints(n, 1, 9)) != total:
            raise WrongAnswer("The sum is wrong.")


@pytest.mark.parametrize(
    "output, message",
    [
        ("1 5 4", None),
        ("  4\n4 2 \n\n", None),
        ("1 5 5", "The sum is wrong."),
        ("0 5 5", "Expected an integer from 1 to 9, but found 0."),
        ("1 5 x", "Expected an integer, but found x."),
        ("1 5 4.0", "Expected an integer, but found 4.0."),
        ("1 5", "There are words missing at the end."),
        ("", "There are words missing at the end."),
        ("1 5 4 1", "There are extra words at the end, starting with 1."),
    ],
)
def test_checker(output, message):
    for problem_id in ["usaco-0", "cses-0"]:
        assert check(problem_id, "3 10", output, "1 2 7") == message


@pytest.mark.parametrize("input, answer", [("3", "1 2 7"), ("3 x", "1 2 7"), ("3 10", "")])
def test_unreadable_test_data_is_not_a_wrong_answer(input, answer):
    with pytest.raises(ValueError):
        check("usaco-0", input, "1 2 7", answer)


@pytest.mark.parametrize("output", ["nan", "inf", "-inf", "1e999", "x", "1,5"])
def test_not_a_number(output):
    @checker("usaco-0")
    def number(input, output, answer):
        output.float()

    assert check("usaco-0", "", "-1.5e3", "") is None
    assert check("usaco-0", "", output, "") == f"Expected a number, but found {output}."
