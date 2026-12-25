"""Decides whether a program's output is right.

Most problems have only one right output; it is compared with the official answer. Each of the
others needs a checker in usaco.py or cses.py:

    @checker("usaco-12345")
    def cow_order(input, output, answer):
        n = input.int()
        order = output.ints(n, 1, n)
        if len(set(order)) < n:
            raise WrongAnswer("A cow appears twice.")

The three arguments are Tokens. A checker doesn't have to look for extra words at the end of the
output. The functions at the end of this file read common parts of outputs.
"""

import math
from collections import Counter

CHECKERS = {}


class WrongAnswer(Exception):
    """The output is wrong. The message tells the person who wrote the program why."""


def checker(*problem_ids):
    def register(function):
        for problem_id in problem_ids:
            CHECKERS[problem_id] = function
        return function

    return register


class Tokens:
    """Reads a text word by word. Raises an error when the text doesn't have what is asked for."""

    def __init__(self, text, error=WrongAnswer):
        self.words = text.split()[::-1]  # the next one is the last
        self.error = error

    def word(self):
        if not self.words:
            raise self.error("There are words missing at the end.")
        return self.words.pop()

    def peek(self):
        """Returns the next word, but doesn't take it."""
        word = self.word()
        self.words.append(word)
        return word

    def int(self, low=-math.inf, high=math.inf):
        word = self.word()
        try:
            number = int(word)
        except ValueError:
            raise self.error(f"Expected an integer, but found {word[:50]}.")
        if not low <= number <= high:
            raise self.error(f"Expected an integer from {low} to {high}, but found {word[:50]}.")
        return number

    def ints(self, n, low=-math.inf, high=math.inf):
        return [self.int(low, high) for _ in range(n)]

    def float(self):
        word = self.word()
        try:
            number = float(word)
        except ValueError:
            number = math.nan
        # A checker would accept nan, because every comparison with it is false.
        if not math.isfinite(number):
            raise self.error(f"Expected a number, but found {word[:50]}.")
        return number

    def end(self):
        if self.words:
            raise self.error(f"There are extra words at the end, starting with {self.words[-1][:50]}.")


def compared_by(problem_id):
    """Says how an output is compared with the official answer. Only a checker accepts other answers."""
    if problem_id in CHECKERS:
        return "checker"
    return "words" if problem_id.startswith("cses-") else "lines"


def check(problem_id, input, output, answer):
    """Returns None if the output is right, otherwise a message that says what is wrong."""
    if problem_id not in CHECKERS:
        if output == answer:  # much faster for long outputs
            return None
        if compared_by(problem_id) == "words":  # line breaks don't matter
            return compare("Word", output.split(), answer.split())
        return compare("Line", lines(output), lines(answer))

    tokens = Tokens(output)
    try:
        CHECKERS[problem_id](Tokens(input, ValueError), tokens, Tokens(answer, ValueError))
        tokens.end()
    except WrongAnswer as e:
        return str(e)


def lines(text):
    """Returns the lines without whitespace at their end, and without empty ones before and after the text."""
    return [line.rstrip() for line in text.strip().splitlines()]


def compare(unit, output, answer):
    for number, (part, expected) in enumerate(zip(output, answer), 1):
        if part != expected:
            if len(part) > 50 or len(expected) > 50:
                return f"{unit} {number} is wrong."
            return f"{unit} {number} should be {expected!r}, not {part!r}."
    if len(output) != len(answer):
        return f"There should be {len(answer)} {unit.lower()}(s), not {len(output)}."


def each_test_case(parameters=0):
    """For inputs that start with the number of test cases. The function checks one of them.

    Some problems have more numbers on the first line. The function gets these too.
    """

    def decorator(function):
        def check(input, output, answer):
            count, *rest = input.ints(1 + parameters)
            for number in range(1, count + 1):
                try:
                    function(input, output, answer, *rest)
                except WrongAnswer as e:
                    raise WrongAnswer(f"Test case {number}: {e}")

        return check

    return decorator


def solvable(output, answer, otherwise="IMPOSSIBLE"):
    """Tells whether there is a solution. If there is none, the output has to say so."""
    first = otherwise.split()[0]
    if answer.peek() != first:
        if output.peek() == first:
            raise WrongAnswer(f"There is a solution, but the output is {otherwise}.")
        return True
    for word in otherwise.split():
        answer.word()
        if output.word() != word:
            raise WrongAnswer(f"There is no solution, so the output should be {otherwise}.")
    return False


def says_yes(output, answer):
    """Reads YES or NO."""
    word, right = output.word(), answer.word()
    if word != right:
        raise WrongAnswer(f"The answer is {right}, not {word[:50]}.")
    return word == "YES"


def best(output, answer, what):
    """Reads a number that has only one right value, for example the smallest number of rooms."""
    number, right = output.int(), answer.int()
    if number != right:
        raise WrongAnswer(f"{what} is {right}, not {number}.")
    return number


def pairs(tokens, count, *limits):
    numbers = tokens.ints(2 * count, *limits)
    return list(zip(numbers[::2], numbers[1::2]))


def letters(output, length, alphabet):
    """Reads a word that has the given length and consists of the given letters."""
    word = output.word() if length else ""
    if len(word) != length:
        raise WrongAnswer(f"Expected {length} characters, but found {len(word)}.")
    if not set(word) <= set(alphabet):
        raise WrongAnswer(f"Expected only the characters {alphabet}, but found {word[:50]}.")
    return word


def permutation(output, n):
    numbers = output.ints(n, 1, n)
    check_distinct(numbers, "number")
    return numbers


def check_distinct(items, noun):
    if len(set(items)) < len(items):
        use(items, set(items), noun)


def use(items, available, noun):
    """Every item has to be available, and none can be used more often than it is available."""
    available = Counter(available)
    for item, count in Counter(items).items():
        if item not in available:
            raise WrongAnswer(f"There is no {noun} {item}.")
        if count > available[item]:
            raise WrongAnswer(f"The {noun} {item} appears too often.")


# These two register their checkers. They come last because they use the functions above.
from . import cses, usaco  # noqa: E402, F401
