import random
from itertools import combinations

import pytest

from checkers import CHECKERS, check
from checkers.usaco import range_queries

WORDS = "bessie noun  elsie noun  nhoj noun  sees transitive-verb  flew intransitive-verb  but conjunction"
TREES = "1  8  7 5  2 1  4 2  5 1  3 2  8 5  6 2  4  8 5  5 1  6 5"
STRINGS = "1  3 6  banana  nabana  banana  nnbaaa"
RANGES = "3  2 2  1 1 2 1  1 1 2 2  2 2  1 1 2 1  1 2 2 2  4 1  2 2 4 3"

# For each problem an input, the official output and other outputs with their messages, None for right ones
EXAMPLES = [
    (129, "4 10  5 6 3 7", "3  2 1 3  1 2  1 4", {
        "3  2 4 3  1 1  1 2": None,
        "4  1 1  1 2  1 3  1 4": "The smallest number of rides is 3, not 4.",
        "3  2 2 1  1 3  1 4": "Ride 1 is too heavy.",
        "3  1 3  1 2  1 4": "Every cow should take exactly one ride.",
        "3": "There are words missing at the end.",
    }),
    (209, "3 20 5  7 0 100", "57.5", {"57.50": None, "57": "The smallest cost is 57.5, not 57.0."}),
    (209, "1 57 5  7", "57", {"57.0": None, "57.5": "The smallest cost is 57.0, not 57.5."}),
    (1184, "3 4  2 1  3 4  2 3", "0  1 3 2", {
        "0  3 1 2": None,
        "0  1 2 3": "The number of hungry cows in this order is 1, not 0.",
        "1  1 2 3": "The smallest number of hungry cows is 0, not 1.",
        "0  3 1 3": "The number 3 appears too often.",
    }),
    (1187, "6  2 2 4 5 6 6", "6  1 6 17 22 27 32", {
        "1  1 2 4 5 6 7": None,
        "1  1 3 5 6 7 8": "For i = 1 the largest j isn't 2.",
        "1  1 2 3 5 6 7": "For i = 2 the largest j isn't 2.",
        "1  2 1 4 5 6 7": "The array isn't sorted.",
    }),
    (1210, "2 3", "1.875", {
        "1.8750018": None,
        "1.8749982": None,
        "1.875002": "The score is 1.875, not 1.875002.",
    }),
    (1235, "1 1  3  1 1  0 100  1 1  6 7", "3  3 1 6", {
        "3  4 1 7": None,
        "3  5 1 6": "Test case 1: The imbalance of these spots is more than 3.",
        "3  3 1 5": "Test case 1: Expected an integer from 6 to 7, but found 5.",
        "4  5 1 6": "Test case 1: The smallest imbalance is 3, not 4.",
    }),
    (1235, "1 0  3  1 1  0 100  1 1  6 7", "3", {
        "3  3 1 6": "There are extra words at the end, starting with 3.",
    }),
    (1252, "2  5 3  GHHGG  2 1  GH", "2  ...GH  2  HG", {
        "2  .GH..  2  GH": None,
        "2  G.H..  2  GH": "Test case 1: Cow 5 doesn't reach a patch.",
        "2  .GH..  2  .G": "Test case 2: The number of patches is 1, not 2.",
        "3  .GH.G  2  GH": "Test case 1: The smallest number of patches is 2, not 3.",
    }),
    (1254, "4  2 1 4 5  1 2  2 3  2 4", "3  3 2 1  4 2 2  2 1 1", {
        "3  2 1 1  4 2 2  3 2 1": None,
        "3  2 1 2  3 2 1  4 2 2": "Barn 2 has only 1 of the 2 bales.",
        "3  3 2 1  4 2 1  2 1 1": "The number of bales in barn 2 is 2 at the end, not 3.",
        "3  4 3 1  4 2 1  2 1 1": "There is no road between the barns 4 and 3.",
        "4  3 2 1  4 2 1  4 2 1  2 1 1": "The smallest number of orders is 3, not 4.",
    }),
    (1256, "3  0 2 2  0 1  0", "1 3 2", {"0 -2 -1": None, "1 3 4": "The range from 1 to 3 is 3, not 2."}),
    (1280, "3  2 4 2", "RRRLLRLL", {
        "RRLRRLLL": None,
        "RRRLLL": "Expected 8 characters, but found 6.",
        "RRRLLLLL": "Bessie leaves the part of the number line from 0 to 3.",
        "RRRRLLLL": "Bessie leaves the part of the number line from 0 to 3.",
        "RRRLRLLL": "The number of crossings of 1.5 is 2, not 4.",
    }),
    (1280, "3  2 4 4", "RRRLLRRLLL", {
        "RRRLRLLRLL": "The number of direction changes is 5, but the minimum is 3.",
    }),
    (1324, f"2  1 1 1  bessie noun  6 1 1  {WORDS}", "0  6  bessie sees elsie but nhoj flew.", {
        "0  6  nhoj flew but elsie sees bessie.": None,
        "0  4  nhoj sees elsie, bessie.": "Test case 2: The largest number of words is 6, not 4.",
        "0  6  nhoj flew but nhoj sees elsie.": "Test case 2: 'nhoj' is used more often than it's in the word bank.",
        "0  6  nhoj, elsie, bessie sees but flew.": "Test case 2: ',' is used more often than it's in the word bank.",
        "0  6  nhoj ran but elsie sees bessie.": "Test case 2: The word ran isn't in the word bank.",
        "0  6  nhoj sees elsie, bessie but flew.": "Test case 2: This isn't a sequence of sentences.",
    }),
    (1331, TREES, "4  2 5  4 8  3 8  7 8", {
        "4  5 2  7 3  4 6  7 8": None,
        "4  4 8  2 5  3 8  7 8": "Test case 1: 4 and 8 aren't two children of the same node.",
        "4  2 2  2 5  4 8  3 8": "Test case 1: 2 and 2 aren't two children of the same node.",
        "4  2 5  6 8  3 8  7 8": "Test case 1: These operations don't lead to the final tree.",
        "3  2 5  4 8  3 8": "Test case 1: The number of merging operations is 4, not 3.",
    }),
    (1399, "1  4 2  1121  1222", "6  2 3  1 2  1 3  1 2  2 1  3 2", {
        "5  2 3  1 2  1 3  1 2  3 1": None,
        "4  2 3  1 2  1 3  1 2": "Test case 1: The number of pours is 4, but the minimum is 5.",
        "5  2 3  1 2  1 3  1 2  2 1": "Test case 1: The liquids aren't separated at the end.",
        "5  3 1  2 3  1 2  1 3  1 2": "Test case 1: It isn't possible to pour from 3 into 1.",
    }),
    (1399, "1  6 3  222222  111112", "1  2 1", {
        "2  2 3  3 1": "Test case 1: The number of pours is 2, but the minimum is 1.",
    }),
    (1399, "2  4 1  1121  1222  4 3  1121  1222", "5  5  2 3  1 2  1 3  1 2  3 1", {
        "5  6  2 3  1 2  1 3  1 2  2 1  3 2": "Test case 2: The number of pours is 6, but the minimum is 5.",
    }),
    (1518, "3  2 1  33 5  10 5", "2  2 0  3  3 23 7  -1", {
        "1  2  5  4 2 15 5 7  -1": None,
        "2  1 1  3  3 23 7  -1": "Test case 1: The xor of the popcounts is 0, not 1.",
        "2  2 0  3  3 23 8  -1": "Test case 2: The sum is 34, not 33.",
        "2  2 0  -1  -1": "Test case 2: There is a solution, but the output is -1.",
        "2  2 0  3  3 23 7  1  10": "Test case 3: There is no solution, so the output should be -1.",
    }),
    (1524, "1 1  3  1 3 2 4  3 1 4 2  5 5 6 6", "1 2 3", {
        "2 1 3": None,
        "1 3 2": "Test case 1: Box 3 is still blocked when it should be removed.",
        "1 2 2": "Test case 1: The number 2 appears too often.",
    }),
    (1524, "1 2  3  1 3 2 4  3 1 4 2  5 5 6 6", "111", {
        "110": "Test case 1: These aren't the boxes that can be removed.",
    }),
    (1540, "2 1  2  COWOWC  1  COW", "3  1 2 3 2 3 1  -1", {
        "2  1 2 2 2 2 1  -1": None,
        "2  1 1 1 2 2 2  -1": "Test case 1: Operation 1 doesn't remove a square string.",
        "4  1 2 3 2 3 4  -1": "Test case 1: The number of operations is 4, but the minimum is 2.",
        "-1  -1": "Test case 1: There is a solution, but the output is -1.",
        "2  1 2 2 2 2 1  1  1 1 1": "Test case 2: There is no solution, so the output should be -1.",
    }),
    (1540, "1 0  2  COWOWC", "2  1 2 2 2 2 1", {
        "3  1 2 3 2 3 1": "Test case 1: The number of operations is 3, but the minimum is 2.",
    }),
    (1566, "2 1  5  JJNNJ  NJNJJ  3  NNN  NNN", "YES  4 5 2 1 3  JJJJN  NO", {
        "YES  5 2 1 3 4  JJJNJ  NO": None,
        "YES  4 5 2 1 3  JJJJJ  NO": "Test case 1: What cow 4 says about the cow to her left doesn't fit.",
        "YES  1 2 3 4 5  JJNJJ  NO": "Test case 1: What cow 1 says about the cow to her right doesn't fit.",
        "NO  NO": "Test case 1: The answer is YES, not NO.",
        "YES  4 5 2 1 3  JJJJN  YES  1 2 3  NNN": "Test case 2: The answer is NO, not YES.",
    }),
    (1589, STRINGS, "3  2 1 2 1  1 1 3 5  2 1 2 5", {
        "1  1 1 1 3": None,
        "1  1 1 1 2": "Test case 1: The first string isn't equal to t at the end.",
        "13": "Test case 1: Expected an integer from 0 to 12, but found 13.",
    }),
    (1597, "2 1  1  10  3  6 1 7", "10  2  1 0  1 10  12  4  2 1  1 5  3 2  3 4", {
        "10  1  1 10  12  3  2 1  3 6  1 5": None,
        "10  1  1 10  13  2  1 6  3 7": "Test case 2: The smallest number of attacks is 12, not 13.",
        "10  1  1 10  12  2  1 6  3 7": "Test case 2: The number of attacks in the runs is 13, not 12.",
        "10  1  1 10  12  2  1 6  3 6": "Test case 2: Some enemies are still alive at the end.",
        "10  1  1 10  12  1  2 12": "Test case 2: A run of 12 isn't possible: enemy 2 has only 1 HP left.",
    }),
    (1597, "1 2  3  6 1 7", "12  3  2 1  3 6  1 5", {
        "12  4  2 1  1 5  3 2  3 4": "Test case 1: Expected an integer from 0 to 3, but found 4.",
    }),
    (1598, RANGES, "-1  1 2  0 3 0 0", {
        "-1  1 2  4 3 2 1": None,
        "-1  2 2  4 3 2 1": "Test case 2: The minimum from 1 to 2 is 2, not 1.",
        "-1  1 2  3 4 2 1": "Test case 3: The maximum from 2 to 4 is 4, not 3.",
        "-1  -1  4 3 2 1": "Test case 2: There is a solution, but the output is -1.",
        "1 2  1 2  4 3 2 1": "Test case 1: There is no solution, so the output should be -1.",
    }),
]


@pytest.mark.parametrize("problem, input, answer, others", EXAMPLES)
def test_example(problem, input, answer, others):
    assert check(f"usaco-{problem}", input, answer, answer) is None
    messages = {output: check(f"usaco-{problem}", input, output, answer) for output in others}
    assert messages == others


def test_every_checker_has_a_test():
    assert {f"usaco-{example[0]}" for example in EXAMPLES} == {id for id in CHECKERS if "usaco" in id}


def test_forklift_with_random_boxes():
    verdicts = set()
    for _ in range(1000):
        x, y = random.sample(range(1, 7), 6), random.sample(range(1, 7), 6)
        boxes = [sorted(x[i : i + 2]) + sorted(y[i : i + 2]) for i in (0, 2, 4)]
        lines = "  ".join(f"{left} {bottom} {right} {top}" for left, right, bottom, top in boxes)
        order = random.sample([1, 2, 3], 3)
        blocked = any(
            boxes[later - 1][0] < boxes[box - 1][1] and boxes[later - 1][2] < boxes[box - 1][3]
            for box, later in combinations(order, 2)
        )
        message = check("usaco-1524", f"1 1  3  {lines}", " ".join(map(str, order)), "1 2 3")
        assert (message is not None) == blocked
        verdicts.add(blocked)
    assert verdicts == {True, False}


def test_range_queries():
    a = random.sample(range(50), 50)
    smallest, largest = range_queries(min, a), range_queries(max, a)
    for l in range(50):
        for r in range(l + 1, 51):
            assert (smallest(l, r), largest(l, r)) == (min(a[l:r]), max(a[l:r]))
