import random
from itertools import combinations

import pytest

from checkers import CHECKERS, check
from checkers.cses import count_inversions, reverse

# For each problem an input, the official output, another right output, a wrong one and its message
EXAMPLES = [
    (1070, "5", "4 2 5 3 1", "2 4 1 3 5", "1 3 2 5 4", "3 and 2 are next to each other."),
    (1087, "ACGTACGT", "AAA", "TTT", "ACG", "The output is a subsequence of the original sequence."),
    (1092, "7", "YES  4  1 2 4 7  3  3 5 6", "YES  3  5 6 3  4  7 4 2 1", "YES  4  1 2 4 6  3  3 5 7",
        "The sums are 13 and 15."),
    (1111, "abacdc", "aba", "cdc", "bac", "The output isn't a palindrome."),
    (1134, "5  2 2 4", "1 2  2 3  2 4  4 5", "2 4  4 5  3 2  2 1", "1 2  2 3  2 5  4 5", "There is no edge (2, 5)."),
    (1164, "3  1 2  2 4  4 4", "2  1 2 1", "2  2 1 2", "2  1 1 2", "Room 1 has two customers on day 2."),
    (1193, "2 3  A..  ..B", "YES 3 RRD", "YES 3 DRR", "YES 3 RDD",
        "Step 3 of the path goes into a wall or out of the map."),
    (1194, "3 5  M.#..  #.A..  #.#..", "YES 2 RR", "YES 2 LD", "YES 2 LU",
        "A monster can be on the square that is reached with step 2."),
    (1197, "4 5  1 2 1  2 4 1  3 1 1  4 1 -3  4 3 -2", "YES  1 2 4 1", "YES  4 1 2 4", "YES  1 2 4 3 1",
        "The length of the cycle is 1, which isn't negative."),
    (1640, "4 8  2 7 5 1", "2 4", "4 2", "3 4", "The sum is 6, not 8."),
    (1641, "4 8  2 7 5 1", "1 3 4", "4 3 1", "4 4 2", "The position 4 appears too often."),
    (1642, "8 15  3 2 5 8 1 3 2 3", "2 4 6 7", "5 8 1 4", "1 2 3 9", "Expected an integer from 1 to 8, but found 9."),
    (1666, "4 2  1 2  3 4", "1  2 3", "1  4 1", "1  2 1", "There is no route from 1 to 3."),
    (1667, "4 4  1 2  1 3  2 4  3 4", "3  1 2 4", "3  1 3 4", "2  1 4",
        "The smallest number of computers is 3, not 2."),
    (1668, "5 3  1 2  1 3  4 5", "1 2 2 1 2", "2 1 1 1 2", "1 2 1 1 2", "1 and 3 are friends, but in the same team."),
    (1669, "5 6  1 3  1 2  5 3  1 5  2 4  4 5", "4  3 5 1 3", "5  1 5 4 2 1", "4  1 2 5 1", "There is no road (2, 5)."),
    (1678, "4 5  1 3  2 1  2 4  3 2  3 4", "4  2 1 3 2", "4  3 2 1 3", "4  1 2 3 1", "There is no flight (1, 2)."),
    (1679, "5 3  1 2  3 1  4 5", "3 4 1 5 2", "4 5 3 1 2", "1 2 3 4 5",
        "Course 3 has to be completed before course 1."),
    (1680, "4 5  1 2  1 3  2 4  3 4  1 4", "3  1 2 4", "3  1 3 4", "2  1 4",
        "The largest number of cities is 3, not 2."),
    (1682, "4 5  1 2  2 3  3 1  1 4  3 4", "NO  4 2", "NO  4 1", "NO  1 4", "It is possible to travel from 1 to 4."),
    (1683, "5 6  1 2  2 3  3 1  3 4  4 5  5 4", "2  1 1 1 2 2", "2  2 2 2 1 1", "2  1 1 2 2 2",
        "Planets 3 and 4 belong to different kingdoms."),
    (1684, "3 5  + 1 + 2  - 1 + 3  + 4 - 2", "- + + + -", "+ + + + -", "- - + + -",
        "No wish of family member 1 becomes true."),
    (1685, "4 5  1 2  2 3  3 1  1 4  3 4", "1  4 2", "1  4 3", "1  1 4", "There is no route from 4 to 1."),
    (1691, "6 8  1 2  1 3  2 3  2 4  2 6  3 5  3 6  4 5", "1 2 6 3 2 4 5 3 1", "1 3 2 4 5 3 6 2 1", "1 2 1 3 2 4 5 3 1",
        "The street (1, 2) appears too often."),
    (1692, "2", "00110", "11001", "01010", "The substring 01 appears too often."),
    (1693, "4 5  1 2  2 1  1 3  3 1  1 4", "1 2 1 3 1 4", "1 3 1 2 1 4", "1 2 1 2 1 4",
        "The teleporter (1, 2) appears too often."),
    (1695, "4 5  1 2  1 3  2 3  3 4  1 4", "2  3 4  1 4", "2  1 4  4 3", "2  1 2  1 3",
        "There is still a route between the bank and the harbor."),
    (1696, "3 2 4  1 1  1 2  2 1  3 1", "2  1 2  3 1", "2  2 1  1 2", "2  1 1  2 1", "The girl 1 appears too often."),
    (1697, "5  1 3 2 0 2", "4  1 2  2 3  2 5  3 5", "4  5 3  2 5  2 3  1 2", "4  1 2  2 3  2 5  4 5",
        "Player 3 plays 1 games instead of 2."),
    (1698, "5  5 2 1 3 4", "2  2  1 3  4 5  1  3 5", "2  1  5 3  2  4 3  1 5", "2  2  1 3  4 5  1  4 5",
        "The array isn't sorted after the last round."),
    (1704, "5  1 2  1 3  3 4  3 5", "2  2 4  4 5", "2  2 5  1 4", "2  4 5  4 5",
        "The network can't do without the connection from 1 to 3."),
    (1709, "3  ..o  o.o  ...", "2  1 2  2 3", "2  2 1  2 3", "2  1 1  1 3",
        "The coin in row 2 and column 1 is still there."),
    (1711, "6 7  1 2  1 3  2 6  3 4  3 5  4 6  5 6", "2  3 1 2 6  4 1 3 4 6", "2  4 1 3 5 6  3 1 2 6",
        "2  3 1 2 6  3 1 2 6", "The teleporter (1, 2) appears too often."),
    (1752, "5 3  1 2  2 3  3 4  3 5", "2  1 4", "2  5 1", "2  4 5", "The distance from office 4 to 5 is only 2."),
    (1755, "AAAACACBA", "AACABACAA", "ACAABAACA", "ACCABACCA",
        "The output doesn't have the same characters as the string."),
    (1756, "3 3  1 2  2 3  3 1", "1 2  3 2  3 1", "1 3  1 2  2 3", "1 2  2 3  3 1", "The graph has a cycle."),
    (2075, "4  2 3 1 4", "2  1 3  2 3", "4  1 3  2 3  3 3  4 4", "1  1 3",
        "The array isn't sorted after the last reversal."),
    (2076, "5 5  1 2  1 4  2 4  3 5  4 5", "2  3 5  4 5", "2  5 4  5 3", "2  3 5  1 2",
        "There is no necessary road (1, 2)."),
    (2077, "5 5  1 2  1 4  2 4  3 5  4 5", "2  4 5", "2  5 4", "2  4 4", "The necessary city 4 appears too often."),
    (2079, "4  1 2  2 3  3 4", "2", "3", "1", "The subtree of 2 has 3 nodes."),
    (2106, "abxabcdycd", "ab", "cd", "bc", "The output doesn't occur twice in the string."),
    (2129, "2  1 2  3 4", "5  1 1  2 2", "5  2 1  1 2", "5  1 1  2 1", "The task 1 appears too often."),
    (2130, "4 5 2  1 2  2 4  1 3  3 4  1 4", "3  2 1 4  3 1 2 4", "3  3 1 3 4  2 1 4", "3  3 1 2 4  3 1 3 4",
        "The routes cost 4 coins, not 3."),
    (2131, "2  1 1  1 1  1 2  3 4", "5  X. .X", "5  .X X.", "5  X. X.", "Column 1 has 2 chosen squares instead of 1."),
    (2177, "3 3  1 2  1 3  2 3", "1 2  2 3  3 1", "2 1  3 2  1 3", "1 2  1 3  2 3", "There is no route from 2 to 1."),
    (2179, "4 4  1 2  2 3  3 4  1 4", "1 2  3 2  3 4  1 4", "2 1  2 3  4 1  4 3", "1 2  2 3  3 4  4 1",
        "The outdegree of node 1 is 1."),
    (2195, "6  2 1  2 5  3 3  4 3  4 4  6 3", "4  2 1  2 5  4 4  6 3", "4  6 3  2 1  2 5  4 4", "4  2 1  2 5  4 3  6 3",
        "There is no hull point (4, 3)."),
    (2205, "2", "00 01 11 10", "11 10 00 01", "00 01 10 11", "01 and 10 don't differ in exactly one bit."),
    (2214, "5 4", "1 5 2 4 3", "3 1 4 5 2", "1 2 3 4 5", "The permutation has 0 inversions, not 4."),
    (2215, "2  5 3  5 2", "2 1 4 5 3  IMPOSSIBLE", "5 2 3 4 1  IMPOSSIBLE", "1 2 3 4 5  IMPOSSIBLE",
        "Test case 1: The longest monotone subsequence has 5 elements, not 3."),
    (2402, "5  2 3 1 5 4", "1 2 1 1 2", "1 2 2 1 1", "1 1 1 1 1", "3 is moved on top of 2, which has to leave first."),
    (2414, "4  4 4 4 6 6 6", "1 3 3 3", "2 2 4 2", "1 3 3 4", "There is no sum 5."),
    (2418, "2  3 3 1 1 3 3  2 2 1 1 2 2", "YES RRDLLDRR  NO", "YES DDRUURDD  NO", "YES RRDDLLUR  NO",
        "Test case 1: The path doesn't end at b."),
    (2423, "2  2 3  1 3", "YES AAB ABB  NO", "YES XYY XXY  NO", "YES AAA BBB  NO",
        "Test case 1: Row 1, column 1 isn't in an L-tromino."),
    (2427, "3  AB..BA", "2  ABBA..  A..ABB", "4  ABBA..  AB..BA  ABBA..  A..ABB", "1  ABBA..",
        "At the end there is a B before an A."),
    (2430, "6", "101", "010", "111", "The string has 3 distinct subsequences, not 6."),
    (2432, "2  1 1  1 1", "X. .X", ".X X.", "XX ..", "Row 1 has 2 chosen squares instead of 1."),
]


@pytest.mark.parametrize("problem, input, answer, other, wrong, message", EXAMPLES)
def test_example(problem, input, answer, other, wrong, message):
    assert check(f"cses-{problem}", input, answer, answer) is None
    assert check(f"cses-{problem}", input, other, answer) is None
    assert check(f"cses-{problem}", input, wrong, answer) == message


def test_every_checker_has_a_test():
    assert {f"cses-{example[0]}" for example in EXAMPLES} | {"cses-1689"} == {id for id in CHECKERS if "cses" in id}


def test_knights_tour():
    rows = """
         8  1 10 13  6  3 20 17
        11 14  7  2 19 16 23  4
        26  9 12 15 24  5 18 21
        49 58 25 28 51 22 33 30
        40 27 50 59 32 29 52 35
        57 48 41 44 37 34 31 62
        42 39 46 55 60 63 36 53
        47 56 43 38 45 54 61 64"""
    tour = [line.split() for line in rows.strip().splitlines()]
    text, mirrored = [" ".join(sum(map(list, grid), [])) for grid in (tour, zip(*tour))]
    assert check("cses-1689", "2 1", text, text) is None
    assert check("cses-1689", "1 2", mirrored, text) is None
    assert check("cses-1689", "1 2", text, text) == "The 1 has to be in row 2 and column 1."
    swapped = text.replace("8 1 10", "10 1 8")
    assert check("cses-1689", "2 1", swapped, text) == "A knight can't move from 7 to 8."


@pytest.mark.parametrize(
    "problem, solvable, output, impossible, none",
    [
        (1070, "4", "2 4 1 3", "3", "NO SOLUTION"),
        (1667, "2 1  1 2", "2  1 2", "3 1  1 2", "IMPOSSIBLE"),
        (2106, "aa", "a", "ab", "-1"),
    ],
)
def test_no_solution(problem, solvable, output, impossible, none):
    problem = f"cses-{problem}"
    assert check(problem, impossible, none, none) is None
    assert check(problem, impossible, output, none) == f"There is no solution, so the output should be {none}."
    assert check(problem, solvable, none, output) == f"There is a solution, but the output is {none}."
    assert check(problem, impossible, none + " 1", none) == "There are extra words at the end, starting with 1."


def test_yes_or_no():
    assert check("cses-1092", "2", "NO", "NO") is None
    assert check("cses-1092", "2", "YES 1 1 1 2", "NO") == "The answer is NO, not YES."
    assert check("cses-1092", "3", "NO", "YES 1 3 2 1 2") == "The answer is YES, not NO."


def test_what_the_statements_leave_open():
    # A cycle may visit a node twice.
    assert check("cses-1197", "3 4  1 2 1  2 1 -2  1 3 0  3 1 0", "YES 1 2 1 3 1", "YES 1 2 1") is None
    # The symbols don't need spaces between them.
    assert check("cses-1684", "1 2  + 1 - 2", "+-", "+ -") is None
    # A new connection may be next to an old one. The official output for the first test has one, too.
    assert check("cses-1704", "3  1 2  2 3", "1  1 3", "1  3 1") is None
    assert check("cses-1704", "4  1 2  1 3  1 4", "2  2 3  1 4", "2  2 3  3 4") is None


def test_reverse():
    numbers = random.sample(range(100), 100)
    reversals = [sorted(random.choices(range(1, 101), k=2)) for _ in range(300)]
    expected = numbers[:]
    for a, b in reversals:
        expected[a - 1 : b] = expected[a - 1 : b][::-1]
    assert reverse(numbers, reversals) == expected


def test_count_inversions():
    numbers = random.sample(range(1, 2501), 2500)
    assert count_inversions(numbers) == sum(a > b for a, b in combinations(numbers, 2))
