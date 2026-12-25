"""Checkers for the USACO problems that accept more than one output.

In the other problems the statement says which solution to print or how to round. 898 and 1563 ask
for any solution, but have only one.
"""

import re
from bisect import bisect
from collections import Counter
from functools import reduce
from itertools import batched, groupby
from math import isclose
from operator import xor

from . import WrongAnswer, best, checker, each_test_case, letters, pairs, permutation, says_yes, solvable


@checker("usaco-129")
def cows_in_a_skyscraper(input, output, answer):
    n, w = input.ints(2)
    weights = input.ints(n)
    cows = []
    # The official output has only the number of rides.
    for ride in range(1, best(output, answer, "The smallest number of rides") + 1):
        group = output.ints(output.int(1, n), 1, n)
        if sum(weights[cow - 1] for cow in group) > w:
            raise WrongAnswer(f"Ride {ride} is too heavy.")
        cows += group
    if sorted(cows) != list(range(1, n + 1)):
        raise WrongAnswer("Every cow should take exactly one ride.")


@checker("usaco-209")
def wifi_setup(input, output, answer):
    # The statement doesn't say how to print the cost, so 57 and 57.0 are both right.
    cost, expected = output.float(), answer.float()
    if cost != expected:
        raise WrongAnswer(f"The smallest cost is {expected}, not {cost}.")


@checker("usaco-1184")
def cereal_2(input, output, answer):
    n, _ = input.ints(2)
    favorites = pairs(input, n)
    hungry = best(output, answer, "The smallest number of hungry cows")
    taken = set()
    for cow in permutation(output, n):
        first, second = favorites[cow - 1]
        taken.add(second if first in taken else first)
    if n - len(taken) != hungry:
        raise WrongAnswer(f"The number of hungry cows in this order is {n - len(taken)}, not {hungry}.")


@checker("usaco-1187")
def tests_for_haybales(input, output, answer):
    n = input.int()
    largest = input.ints(n)
    k = output.int(1, 10**18)
    x = output.ints(n, 0, 10**18)
    if x != sorted(x):
        raise WrongAnswer("The array isn't sorted.")
    for i, j in enumerate(largest):
        if x[j - 1] > x[i] + k or j < n and x[j] <= x[i] + k:
            raise WrongAnswer(f"For i = {i + 1} the largest j isn't {j}.")


@checker("usaco-1210")
def cow_camp(input, output, answer):
    score, expected = output.float(), answer.float()
    if not isclose(score, expected, rel_tol=1e-6, abs_tol=1e-6):
        raise WrongAnswer(f"The score is {expected}, not {score}.")


@checker("usaco-1235")
@each_test_case(parameters=1)
def balancing_a_tree(input, output, answer, wants_spots):
    n = input.int()
    parents = input.ints(n - 1)
    limits = pairs(input, n)
    imbalance = best(output, answer, "The smallest imbalance")
    if not wants_spots:
        return
    answer.ints(n)
    spots = [output.int(low, high) for low, high in limits]
    # The smallest and the largest number of spots on the way from the root to each node.
    low, high = spots[:1], spots[:1]
    for s, parent in zip(spots[1:], parents):
        low.append(min(s, low[parent - 1]))
        high.append(max(s, high[parent - 1]))
        if max(s - low[-1], high[-1] - s) > imbalance:
            raise WrongAnswer(f"The imbalance of these spots is more than {imbalance}.")


@checker("usaco-1252")
@each_test_case()
def feeding_the_cows(input, output, answer):
    n, k = input.ints(2)
    cows = input.word()
    count = best(output, answer, "The smallest number of patches")
    answer.word()
    patches = letters(output, n, ".GH")
    if n - patches.count(".") != count:
        raise WrongAnswer(f"The number of patches is {n - patches.count('.')}, not {count}.")
    for i, breed in enumerate(cows):
        if patches.find(breed, max(i - k, 0), i + k + 1) == -1:
            raise WrongAnswer(f"Cow {i + 1} doesn't reach a patch.")


@checker("usaco-1254")
def barn_tree(input, output, answer):
    n = input.int()
    bales = input.ints(n)
    goal = sum(bales) // n
    roads = set(pairs(input, n - 1))
    for _ in range(best(output, answer, "The smallest number of orders")):
        source, destination, amount = output.ints(3, 1)
        if (source, destination) not in roads and (destination, source) not in roads:
            raise WrongAnswer(f"There is no road between the barns {source} and {destination}.")
        if amount > bales[source - 1]:
            raise WrongAnswer(f"Barn {source} has only {bales[source - 1]} of the {amount} bales.")
        bales[source - 1] -= amount
        bales[destination - 1] += amount
    for barn, amount in enumerate(bales, 1):
        if amount != goal:
            raise WrongAnswer(f"The number of bales in barn {barn} is {amount} at the end, not {goal}.")


@checker("usaco-1256")
def range_reconstruction(input, output, answer):
    n = input.int()
    b = output.ints(n, -(10**9), 10**9)
    for i in range(n):
        low = high = b[i]
        for j in range(i, n):
            low, high = min(low, b[j]), max(high, b[j])
            expected = input.int()
            if high - low != expected:
                raise WrongAnswer(f"The range from {i + 1} to {j + 1} is {high - low}, not {expected}.")


@checker("usaco-1280")
def moo_route(input, output, answer):
    n = input.int()
    expected = input.ints(n)
    route, best_route = letters(output, sum(expected), "LR"), answer.word()
    crossings = [0] * n
    x = 0
    for move in route:
        if move == "L":
            x -= 1
        if not 0 <= x < n:
            raise WrongAnswer(f"Bessie leaves the part of the number line from 0 to {n}.")
        crossings[x] += 1
        if move == "R":
            x += 1
    for x in range(n):
        if crossings[x] != expected[x]:
            raise WrongAnswer(f"The number of crossings of {x}.5 is {crossings[x]}, not {expected[x]}.")
    changes, fewest = (r.count("LR") + r.count("RL") for r in (route, best_route))
    if changes > fewest:
        raise WrongAnswer(f"The number of direction changes is {changes}, but the minimum is {fewest}.")


@checker("usaco-1324")
@each_test_case()
def moo_language(input, output, answer):
    n, commas, periods = input.ints(3)
    bank = [(input.word(), input.word()) for _ in range(n)]
    kinds = dict(bank)
    left = Counter(word for word, _ in bank)
    left.update({",": commas, ".": periods})
    text = ""
    for _ in range(best(output, answer, "The largest number of words")):
        answer.word()
        word, mark = re.fullmatch("(.*?)([.,]?)", output.word()).groups()
        if word not in kinds:
            raise WrongAnswer(f"The word {word[:50]} isn't in the word bank.")
        left.subtract([word, *mark])
        text += kinds[word][0] + mark
    for word, number in left.items():
        if number < 0:
            raise WrongAnswer(f"{word!r} is used more often than it's in the word bank.")
    sentence = "n(i|tn(,n)*)"
    if not re.fullmatch(f"({sentence}(c{sentence})?[.])*", text):
        raise WrongAnswer("This isn't a sequence of sentences.")


@checker("usaco-1331")
@each_test_case()
def tree_merging(input, output, answer):
    parents = dict(pairs(input, input.int() - 1))
    goal = dict(pairs(input, input.int() - 1))
    count = best(output, answer, "The number of merging operations")
    answer.ints(2 * count)
    for pair in pairs(output, count):
        a, b = sorted(pair)
        if a == b or a not in parents or parents[a] != parents.get(b):
            raise WrongAnswer(f"{a} and {b} aren't two children of the same node.")
        del parents[a]
        parents = {child: b if parent == a else parent for child, parent in parents.items()}
    if parents != goal:
        raise WrongAnswer("These operations don't lead to the final tree.")


@checker("usaco-1399")
@each_test_case()
def test_tubes(input, output, answer):
    _, p = input.ints(2)
    # Only the order of the colors matters, not how much there is of each.
    tubes = [[color for color, _ in groupby(input.word())] for _ in range(2)] + [[]]
    # The official output can have more pours than necessary. This is the formula from the official solution.
    fewest = len(tubes[0]) + len(tubes[1]) - 2 + (tubes[0][0] == tubes[1][0])
    if fewest > 1:
        fewest += 1
    pours = output.int()
    if not fewest <= pours <= fewest + (5 if p == 2 else 0):
        raise WrongAnswer(f"The number of pours is {pours}, but the minimum is {fewest}.")
    if p == 1:
        return
    for source, destination in pairs(output, pours, 1, 3):
        if source == destination or not tubes[source - 1]:
            raise WrongAnswer(f"It isn't possible to pour from {source} into {destination}.")
        color = tubes[source - 1].pop()
        if tubes[destination - 1][-1:] != [color]:
            tubes[destination - 1].append(color)
    if tubes not in ([["1"], ["2"], []], [["2"], ["1"], []]):
        raise WrongAnswer("The liquids aren't separated at the end.")


@checker("usaco-1518")
@each_test_case()
def sequence_construction(input, output, answer):
    m, k = input.ints(2)
    if not solvable(output, answer, "-1"):
        return
    answer.ints(answer.int())
    a = output.ints(output.int(0, 100), 0, m)
    if sum(a) != m:
        raise WrongAnswer(f"The sum is {sum(a)}, not {m}.")
    popcounts = reduce(xor, (x.bit_count() for x in a))
    if popcounts != k:
        raise WrongAnswer(f"The xor of the popcounts is {popcounts}, not {k}.")


@checker("usaco-1524")
@each_test_case(parameters=1)
def forklift_certified(input, output, answer, mode):
    n = input.int()
    boxes = list(batched(input.ints(4 * n), 4))
    if mode == 2:
        if output.word() != answer.word():
            raise WrongAnswer("These aren't the boxes that can be removed.")
        return
    # Goes backwards through the order, so that the boxes seen so far are the ones still there. Only
    # southwest corners with no other one to their southwest matter: they go down from left to right.
    xs, ys = [], []
    for box in reversed(permutation(output, n)):
        x1, y1, x2, y2 = boxes[box - 1]
        i = bisect(xs, x2)
        if i and ys[i - 1] < y2:
            raise WrongAnswer(f"Box {box} is still blocked when it should be removed.")
        i = j = bisect(xs, x1)
        if i and ys[i - 1] < y1:
            continue
        while j < len(ys) and ys[j] > y1:
            j += 1
        xs[i:j], ys[i:j] = [x1], [y1]


@checker("usaco-1540")
@each_test_case(parameters=1)
def cow_splits(input, output, answer, k):
    n, s = input.int(), input.word()
    if not solvable(output, answer, "-1"):
        return
    answer.ints(1 + 3 * n)
    # Two operations are always enough, see the official solution. The official output can have one more.
    fewest = 1 if s[: len(s) // 2] == s[len(s) // 2 :] else 2
    count = output.int()
    if not fewest <= count <= fewest + k:
        raise WrongAnswer(f"The number of operations is {count}, but the minimum is {fewest}.")
    removed = [[] for _ in range(count)]
    for letter, operation in zip(s, output.ints(3 * n, 1, count)):
        removed[operation - 1].append(letter)
    for operation, word in enumerate(removed, 1):
        half = len(word) // 2
        if word[:half] != word[half:]:
            raise WrongAnswer(f"Operation {operation} doesn't remove a square string.")


@checker("usaco-1566")
@each_test_case(parameters=1)
def cow_libi_2(input, output, answer, wants_circle):
    n, left, right = input.int(), input.word(), input.word()
    if not says_yes(output, answer) or not wants_circle:
        return
    answer.ints(n)
    answer.word()
    circle, farmers = permutation(output, n), letters(output, n, "JN")
    for i, cow in enumerate(circle):
        truthful = farmers[i] == "J"
        if (left[cow - 1] == farmers[i - 1]) != truthful:
            raise WrongAnswer(f"What cow {cow} says about the cow to her left doesn't fit.")
        if (right[cow - 1] == farmers[(i + 1) % n]) != truthful:
            raise WrongAnswer(f"What cow {cow} says about the cow to her right doesn't fit.")


@checker("usaco-1589")
@each_test_case()
def swap_to_win(input, output, answer):
    n, m = input.ints(2)
    t = input.word()
    s = [list(input.word()) for _ in range(n)]
    for _ in range(output.int(0, 2 * m)):
        if output.int(1, 2) == 1:
            x, p, q = output.int(1, n) - 1, output.int(1, m) - 1, output.int(1, m) - 1
            s[x][p], s[x][q] = s[x][q], s[x][p]
        else:
            x, y, k = output.int(1, n) - 1, output.int(1, n) - 1, output.int(1, m) - 1
            s[x][k], s[y][k] = s[y][k], s[x][k]
    if s[0] != list(t):
        raise WrongAnswer("The first string isn't equal to t at the end.")


@checker("usaco-1597")
@each_test_case(parameters=1)
def blast_damage(input, output, answer, m):
    n = input.int()
    hp = [0] + input.ints(n) + [0]
    fewest = best(output, answer, "The smallest number of attacks")
    if m == 0:
        return
    answer.ints(2 * answer.int())
    attacks = 0
    # f(N) from the statement is the largest odd number up to N, see the official solution.
    for _ in range(output.int(0, 2 * n if m == 1 else n - 1 + n % 2)):
        i, r = output.int(1, n), output.int(0, 10**9)
        if r > hp[i]:
            raise WrongAnswer(f"A run of {r} isn't possible: enemy {i} has only {hp[i]} HP left.")
        for j in i - 1, i, i + 1:
            hp[j] = max(hp[j] - r, 0)
        attacks += r
    if attacks != fewest:
        raise WrongAnswer(f"The number of attacks in the runs is {attacks}, not {fewest}.")
    if any(hp):
        raise WrongAnswer("Some enemies are still alive at the end.")


@checker("usaco-1598")
@each_test_case()
def min_max_subarrays_2(input, output, answer):
    n, q = input.ints(2)
    constraints = list(batched(input.ints(4 * q), 4))
    if not solvable(output, answer, "-1"):
        return
    answer.ints(n)
    a = output.ints(n, 0, 10**9)
    minimum, maximum = range_queries(min, a), range_queries(max, a)
    for t, l, r, k in constraints:
        name, value = ("minimum", minimum(l - 1, r)) if t == 1 else ("maximum", maximum(l - 1, r))
        if value != k:
            raise WrongAnswer(f"The {name} from {l} to {r} is {value}, not {k}.")


def range_queries(pick, a):
    """Returns a function that gives the smallest or largest number (pick is min or max) of a[l:r]."""
    table = [a]  # table[i][l] is for a[l:l + 2**i].
    while 2 ** len(table) <= len(a):
        table.append(list(map(pick, table[-1], table[-1][2 ** (len(table) - 1) :])))

    def query(l, r):
        i = (r - l).bit_length() - 1
        return pick(table[i][l], table[i][r - 2**i])

    return query
