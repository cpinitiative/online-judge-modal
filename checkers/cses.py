"""Checkers for the CSES problems that accept more than one output.

The official output tells whether there is a solution and what the best value is. The other
problems have only one right output, also those with decimals: their statements say how to round.
"""

import math
from array import array
from bisect import bisect, bisect_left, insort
from collections import Counter, defaultdict
from itertools import accumulate, batched, chain, combinations, pairwise
from random import getrandbits
from string import ascii_uppercase

from . import (
    WrongAnswer,
    best,
    check_distinct,
    checker,
    each_test_case,
    letters,
    pairs,
    permutation,
    says_yes,
    solvable,
    use,
)

# Graphs are lists of edges (a, b).


def undirected(edges):
    return [(a, b) if a < b else (b, a) for a, b in edges]


def both_ways(edges):
    return edges + [(b, a) for a, b in edges]


def explore(starts, edges):
    """Finds all nodes that can be reached, nearest first. Maps each one to the node before it."""
    neighbors = defaultdict(list)
    for a, b in edges:
        neighbors[a].append(b)
    before = dict.fromkeys(starts)
    todo = list(starts)
    for a in todo:
        for b in neighbors[a]:
            if b not in before:
                before[b] = a
                todo.append(b)
    return before


def check_connected(n, edges):
    """There has to be a route from every node to every other node."""
    there = explore([1], edges)
    back = explore([1], [(b, a) for a, b in edges])
    for node in range(1, n + 1):
        if node not in there:
            raise WrongAnswer(f"There is no route from 1 to {node}.")
        if node not in back:
            raise WrongAnswer(f"There is no route from {node} to 1.")


def check_ends(route, start, end):
    if (route[0], route[-1]) != (start, end):
        raise WrongAnswer(f"A route should lead from {start} to {end}, not from {route[0]} to {route[-1]}.")


def check_round_trip(route, edges, noun):
    check_ends(route, route[0], route[0])
    check_distinct(route[1:], "city")
    use(pairwise(route), edges, noun)


def read_routes(output, count, n, teleporters):
    """Reads routes from 1 to n that don't share a teleporter. Returns how many teleporters they use."""
    used = []
    for _ in range(count):
        route = output.ints(output.int(2, len(teleporters) + 1), 1, n)
        check_ends(route, 1, n)
        used += pairwise(route)
    use(used, teleporters, "teleporter")
    return len(used)


def read_directions(output, edges, n):
    """Reads the edges in any order, each of them in one of its two directions."""
    directed = pairs(output, len(edges), 1, n)
    use(undirected(directed), undirected(edges), "edge")
    return directed


# Maps are texts with all lines one after the other and walls around them. The square in row y and
# column x is at y * width + x, where rows start from 1, columns from 0 and width = columns + 1.


def fence(lines):
    width = len(lines[0]) + 1
    return "#" * width + "#".join(lines) + "#" * (width + 1)


def walk(squares, width, start, path):
    """Returns all squares on a path."""
    steps = {"U": -width, "D": width, "L": -1, "R": 1}
    route = [start]
    for letter in path:
        square = route[-1] + steps[letter]
        if squares[square] == "#":
            raise WrongAnswer(f"Step {len(route)} of the path goes into a wall or out of the map.")
        route.append(square)
    return route


@checker("cses-1070")
def permutations(input, output, answer):
    n = input.int()
    if solvable(output, answer, "NO SOLUTION"):
        for a, b in pairwise(permutation(output, n)):
            if abs(a - b) == 1:
                raise WrongAnswer(f"{a} and {b} are next to each other.")


@checker("cses-1087")
def shortest_subsequence(input, output, answer):
    original = input.word()
    place = 0
    for letter in letters(output, len(answer.word()), "ACGT"):
        place = original.find(letter, place) + 1
        if place == 0:
            return
    raise WrongAnswer("The output is a subsequence of the original sequence.")


@checker("cses-1092")
def two_sets(input, output, answer):
    n = input.int()
    if says_yes(output, answer):
        first = output.ints(output.int(0, n), 1, n)
        second = output.ints(output.int(0, n), 1, n)
        check_distinct(first + second, "number")
        if len(first + second) < n:
            raise WrongAnswer("There is a number missing.")
        if sum(first) != sum(second):
            raise WrongAnswer(f"The sums are {sum(first)} and {sum(second)}.")


@checker("cses-1111")
def longest_palindrome(input, output, answer):
    text, word, right = input.word(), output.word(), answer.word()
    if len(word) != len(right):
        raise WrongAnswer(f"The longest palindrome has {len(right)} characters, not {len(word)}.")
    if word != word[::-1]:
        raise WrongAnswer("The output isn't a palindrome.")
    if word not in text:
        raise WrongAnswer("The output isn't a part of the string.")


@checker("cses-1134")
def prufer_code(input, output, answer):
    n = input.int()
    use(undirected(pairs(output, n - 1, 1, n)), undirected(pairs(answer, n - 1)), "edge")


@checker("cses-1164")
def room_allocation(input, output, answer):
    n = input.int()
    customers = pairs(input, n)
    k = best(output, answer, "The smallest number of rooms")
    departures = [0] * (k + 1)
    for (arrival, departure), room in sorted(zip(customers, output.ints(n, 1, k))):
        if arrival <= departures[room]:
            raise WrongAnswer(f"Room {room} has two customers on day {arrival}.")
        departures[room] = departure


@checker("cses-1193")
def labyrinth(input, output, answer):
    n, m = input.ints(2)
    squares = fence([input.word() for _ in range(n)])
    if says_yes(output, answer):
        path = letters(output, best(output, answer, "The length of the shortest path"), "UDLR")
        route = walk(squares, m + 1, squares.index("A"), path)
        if squares[route[-1]] != "B":
            raise WrongAnswer("The path doesn't end at B.")


@checker("cses-1194")
def monsters(input, output, answer):
    n, m = input.ints(2)
    width = m + 1
    squares = fence([input.word() for _ in range(n)])
    if not says_yes(output, answer):
        return
    route = walk(squares, width, squares.index("A"), letters(output, output.int(0, n * m), "UDLR"))

    # The number of steps after which a monster can be on a square.
    steps = {square: 0 for square, kind in enumerate(squares) if kind == "M"}
    todo = list(steps)
    for a in todo:
        for b in (a - width, a + width, a - 1, a + 1):
            if squares[b] != "#" and b not in steps:
                steps[b] = steps[a] + 1
                todo.append(b)

    for step, square in enumerate(route):
        if steps.get(square, math.inf) <= step:
            raise WrongAnswer(f"A monster can be on the square that is reached with step {step}.")
    row, column = divmod(route[-1], width)
    if 1 < row < n and 0 < column < m - 1:
        raise WrongAnswer("The path doesn't end at the boundary.")


@checker("cses-1197")
def cycle_finding(input, output, answer):
    n, m = input.ints(2)
    lengths = {}
    for _ in range(m):
        a, b, c = input.ints(3)
        lengths[a, b] = min(c, lengths.get((a, b), c))
    if says_yes(output, answer):
        cycle = output.ints(len(output.words), 1, n)
        if len(cycle) < 2 or cycle[0] != cycle[-1]:
            raise WrongAnswer("The cycle has to end where it starts.")
        length = 0
        for a, b in pairwise(cycle):
            if (a, b) not in lengths:
                raise WrongAnswer(f"There is no edge from {a} to {b}.")
            length += lengths[a, b]
        if length >= 0:
            raise WrongAnswer(f"The length of the cycle is {length}, which isn't negative.")


@checker("cses-1640", "cses-1641", "cses-1642")
def sum_of_values(input, output, answer):
    n, x = input.ints(2)
    values = input.ints(n)
    if solvable(output, answer):
        positions = output.ints(len(answer.words), 1, n)
        check_distinct(positions, "position")
        total = sum(values[position - 1] for position in positions)
        if total != x:
            raise WrongAnswer(f"The sum is {total}, not {x}.")


@checker("cses-1666")
def building_roads(input, output, answer):
    n, m = input.ints(2)
    roads = pairs(input, m)
    roads += pairs(output, best(output, answer, "The smallest number of roads"), 1, n)
    reached = explore([1], both_ways(roads))
    for city in range(1, n + 1):
        if city not in reached:
            raise WrongAnswer(f"There is no route from 1 to {city}.")


@checker("cses-1667")
def message_route(input, output, answer):
    n, m = input.ints(2)
    connections = pairs(input, m)
    if solvable(output, answer):
        route = output.ints(best(output, answer, "The smallest number of computers"), 1, n)
        check_ends(route, 1, n)
        use(pairwise(route), both_ways(connections), "connection")


@checker("cses-1668")
def building_teams(input, output, answer):
    n, m = input.ints(2)
    friends = pairs(input, m)
    if solvable(output, answer):
        teams = output.ints(n, 1, 2)
        for a, b in friends:
            if teams[a - 1] == teams[b - 1]:
                raise WrongAnswer(f"{a} and {b} are friends, but in the same team.")


@checker("cses-1669")
def round_trip(input, output, answer):
    n, m = input.ints(2)
    roads = pairs(input, m)
    if solvable(output, answer):
        check_round_trip(output.ints(output.int(4, n + 1), 1, n), both_ways(roads), "road")


@checker("cses-1678")
def round_trip_2(input, output, answer):
    n, m = input.ints(2)
    flights = pairs(input, m)
    if solvable(output, answer):
        check_round_trip(output.ints(output.int(3, n + 1), 1, n), flights, "flight")


@checker("cses-1679")
def course_schedule(input, output, answer):
    n, m = input.ints(2)
    requirements = pairs(input, m)
    if solvable(output, answer):
        position = {course: i for i, course in enumerate(permutation(output, n))}
        for a, b in requirements:
            if position[a] > position[b]:
                raise WrongAnswer(f"Course {a} has to be completed before course {b}.")


@checker("cses-1680")
def longest_flight_route(input, output, answer):
    n, m = input.ints(2)
    flights = pairs(input, m)
    if solvable(output, answer):
        route = output.ints(best(output, answer, "The largest number of cities"), 1, n)
        check_ends(route, 1, n)
        use(pairwise(route), flights, "flight")


@checker("cses-1682")
def flight_routes_check(input, output, answer):
    n, m = input.ints(2)
    flights = pairs(input, m)
    if not says_yes(output, answer):
        a, b = output.ints(2, 1, n)
        if b in explore([a], flights):
            raise WrongAnswer(f"It is possible to travel from {a} to {b}.")


@checker("cses-1683")
def planets_and_kingdoms(input, output, answer):
    n = input.int()
    k = best(output, answer, "The number of kingdoms")
    # Each of the k kingdoms needs a label, so it is enough that no label is used for two kingdoms.
    first = {}
    for planet, (label, kingdom) in enumerate(zip(output.ints(n, 1, k), answer.ints(n)), 1):
        other, other_kingdom = first.setdefault(label, (planet, kingdom))
        if kingdom != other_kingdom:
            raise WrongAnswer(f"Planets {other} and {planet} belong to different kingdoms.")


@checker("cses-1684")
def giant_pizza(input, output, answer):
    n, m = input.ints(2)
    wishes = [[(input.word(), input.int()) for _ in range(2)] for _ in range(n)]
    if solvable(output, answer):
        # The statement asks for m symbols and doesn't say that there have to be spaces between them.
        toppings = ""
        while output.words:
            toppings += output.word()
        if len(toppings) != m or not set(toppings) <= set("+-"):
            raise WrongAnswer(f"Expected {m} symbols + or -.")
        for person, wish in enumerate(wishes, 1):
            if all(toppings[x - 1] != symbol for symbol, x in wish):
                raise WrongAnswer(f"No wish of family member {person} becomes true.")


@checker("cses-1685")
def new_flight_routes(input, output, answer):
    n, m = input.ints(2)
    flights = pairs(input, m)
    flights += pairs(output, best(output, answer, "The smallest number of new flights"), 1, n)
    check_connected(n, flights)


@checker("cses-1689")
def knights_tour(input, output, answer):
    x, y = input.ints(2)
    numbers = output.ints(64, 1, 64)
    check_distinct(numbers, "number")
    route = [divmod(numbers.index(number), 8) for number in range(1, 65)]
    if route[0] != (y - 1, x - 1):
        raise WrongAnswer(f"The 1 has to be in row {y} and column {x}.")
    for number, ((row, column), (next_row, next_column)) in enumerate(pairwise(route), 1):
        if {abs(row - next_row), abs(column - next_column)} != {1, 2}:
            raise WrongAnswer(f"A knight can't move from {number} to {number + 1}.")


@checker("cses-1691")
def mail_delivery(input, output, answer):
    n, m = input.ints(2)
    streets = pairs(input, m)
    if solvable(output, answer):
        route = output.ints(m + 1, 1, n)
        check_ends(route, 1, 1)
        use(undirected(pairwise(route)), undirected(streets), "street")


@checker("cses-1692")
def de_bruijn_sequence(input, output, answer):
    n = input.int()
    bits = letters(output, 2**n + n - 1, "01")
    check_distinct([bits[i : i + n] for i in range(2**n)], "substring")


@checker("cses-1693")
def teleporters_path(input, output, answer):
    n, m = input.ints(2)
    teleporters = pairs(input, m)
    if solvable(output, answer):
        route = output.ints(m + 1, 1, n)
        check_ends(route, 1, n)
        use(pairwise(route), teleporters, "teleporter")


@checker("cses-1695")
def police_chase(input, output, answer):
    n, m = input.ints(2)
    streets = undirected(pairs(input, m))
    k = best(output, answer, "The smallest number of streets")
    closed = undirected(pairs(output, k, 1, n))
    use(closed, streets, "street")
    if n in explore([1], both_ways(list(set(streets) - set(closed)))):
        raise WrongAnswer("There is still a route between the bank and the harbor.")


@checker("cses-1696")
def school_dance(input, output, answer):
    n, m, k = input.ints(3)
    potential = pairs(input, k)
    dances = pairs(output, best(output, answer, "The largest number of pairs"))
    use(dances, potential, "potential pair")
    check_distinct([boy for boy, girl in dances], "boy")
    check_distinct([girl for boy, girl in dances], "girl")


@checker("cses-1697")
def chess_tournament(input, output, answer):
    n = input.int()
    wishes = input.ints(n)
    if solvable(output, answer):
        games = undirected(pairs(output, best(output, answer, "The number of games"), 1, n))
        check_distinct(games, "game")
        for a, b in games:
            if a == b:
                raise WrongAnswer(f"Player {a} can't play against themselves.")
        counts = Counter(chain(*games))
        for player, wish in enumerate(wishes, 1):
            if counts[player] != wish:
                raise WrongAnswer(f"Player {player} plays {counts[player]} games instead of {wish}.")


@checker("cses-1698")
def swap_round_sorting(input, output, answer):
    n = input.int()
    numbers = [0] + input.ints(n)
    for _ in range(best(output, answer, "The smallest number of rounds")):
        swaps = pairs(output, output.int(0, n // 2), 1, n)
        check_distinct(list(chain(*swaps)), "index")
        for a, b in swaps:
            numbers[a], numbers[b] = numbers[b], numbers[a]
    if numbers != list(range(n + 1)):
        raise WrongAnswer("The array isn't sorted after the last round.")


@checker("cses-1704")
def network_renovation(input, output, answer):
    n = input.int()
    before = explore([1], both_ways(pairs(input, n - 1)))
    new = pairs(output, best(output, answer, "The smallest number of new connections"), 1, n)
    # Both ends of a new connection get the same random number. If the xor of all numbers in a
    # subtree is zero, no new connection leaves it.
    marks = dict.fromkeys(before, 0)
    for a, b in new:
        number = getrandbits(64)
        marks[a] ^= number
        marks[b] ^= number
    for node in list(before)[:0:-1]:
        if marks[node] == 0:
            raise WrongAnswer(f"The network can't do without the connection from {before[node]} to {node}.")
        marks[before[node]] ^= marks[node]


@checker("cses-1709")
def coin_grid(input, output, answer):
    n = input.int()
    grid = [input.word() for _ in range(n)]
    moves = [(output.int(1, 2), output.int(1, n)) for _ in range(best(output, answer, "The smallest number of moves"))]
    for row in range(1, n + 1):
        for column in range(1, n + 1):
            if grid[row - 1][column - 1] == "o" and (1, row) not in moves and (2, column) not in moves:
                raise WrongAnswer(f"The coin in row {row} and column {column} is still there.")


@checker("cses-1711")
def distinct_routes(input, output, answer):
    n, m = input.ints(2)
    teleporters = pairs(input, m)
    read_routes(output, best(output, answer, "The largest number of days"), n, teleporters)


@checker("cses-1752")
def creating_offices(input, output, answer):
    n, d = input.ints(2)
    roads = pairs(input, n - 1)
    offices = output.ints(best(output, answer, "The largest number of offices"), 1, n)
    check_distinct(offices, "city")
    nearest = {}
    for city, previous in explore(offices, both_ways(roads)).items():
        office, distance = nearest.get(previous, (city, -1))
        nearest[city] = office, distance + 1
    for a, b in roads:
        (office1, distance1), (office2, distance2) = nearest[a], nearest[b]
        distance = distance1 + 1 + distance2
        if office1 != office2 and distance < d:
            raise WrongAnswer(f"The distance from office {office1} to {office2} is only {distance}.")


@checker("cses-1755")
def palindrome_reorder(input, output, answer):
    text = input.word()
    if solvable(output, answer, "NO SOLUTION"):
        word = output.word()
        if word != word[::-1]:
            raise WrongAnswer("The output isn't a palindrome.")
        if Counter(word) != Counter(text):
            raise WrongAnswer("The output doesn't have the same characters as the string.")


@checker("cses-1756")
def acyclic_graph_edges(input, output, answer):
    n, m = input.ints(2)
    directed = read_directions(output, pairs(input, m), n)
    # Remove nodes without incoming edges as long as there are any.
    incoming = Counter(b for a, b in directed)
    outgoing = defaultdict(list)
    for a, b in directed:
        outgoing[a].append(b)
    removed = [node for node in range(1, n + 1) if node not in incoming]
    for a in removed:
        for b in outgoing[a]:
            incoming[b] -= 1
            if incoming[b] == 0:
                removed.append(b)
    if len(removed) < n:
        raise WrongAnswer("The graph has a cycle.")


@checker("cses-2075")
def reversal_sorting(input, output, answer):
    n = input.int()
    numbers = input.ints(n)
    reversals = pairs(output, output.int(0, n), 1, n)
    for a, b in reversals:
        if a > b:
            raise WrongAnswer(f"There is no subarray from position {a} to position {b}.")
    if reverse(numbers, reversals) != list(range(1, n + 1)):
        raise WrongAnswer("The array isn't sorted after the last reversal.")


def reverse(numbers, reversals):
    """Reverses subarrays. One by one it would take a minute, so this does 64 at a time."""
    n = len(numbers)
    # The numbers and their mirror image: every piece of the array is in it in both directions.
    line = memoryview(array("i", numbers + numbers[::-1]))
    for i in range(0, len(reversals), 64):
        # The pieces that the reversals cut the array into: where each one starts, and how far away
        # from there it is in the line.
        starts, shifts = [0, n], [0]
        for a, b in reversals[i : i + 64]:
            for cut in (a - 1, b):
                piece = bisect_left(starts, cut)
                if starts[piece] != cut:
                    starts.insert(piece, cut)
                    shifts.insert(piece, shifts[piece - 1])
            first, last = bisect_left(starts, a - 1), bisect_left(starts, b)
            both = a - 1 + b
            starts[first:last] = [both - start for start in starts[last:first:-1]]
            both = 2 * n - both
            shifts[first:last] = [both - shift for shift in reversed(shifts[first:last])]
        pieces = [(start + shift, end + shift) for start, end, shift in zip(starts, starts[1:], shifts)]
        pieces += [(2 * n - end, 2 * n - start) for start, end in reversed(pieces)]
        line = memoryview(b"".join([line[start:end] for start, end in pieces])).cast("i")
    return line[:n].tolist()


@checker("cses-2076")
def necessary_roads(input, output, answer):
    n = input.int()
    k = best(output, answer, "The number of necessary roads")
    use(undirected(pairs(output, k, 1, n)), undirected(pairs(answer, k)), "necessary road")


@checker("cses-2077")
def necessary_cities(input, output, answer):
    n = input.int()
    k = best(output, answer, "The number of necessary cities")
    use(output.ints(k, 1, n), answer.ints(k), "necessary city")


@checker("cses-2079")
def finding_a_centroid(input, output, answer):
    n = input.int()
    edges = pairs(input, n - 1)
    before = explore([output.int(1, n)], both_ways(edges))
    sizes = dict.fromkeys(before, 1)
    for node in list(before)[:0:-1]:
        if sizes[node] > n // 2:
            raise WrongAnswer(f"The subtree of {node} has {sizes[node]} nodes.")
        sizes[before[node]] += sizes[node]


@checker("cses-2106")
def repeating_substring(input, output, answer):
    text = input.word()
    if solvable(output, answer, "-1"):
        word, right = output.word(), answer.word()
        if len(word) != len(right):
            raise WrongAnswer(f"The longest repeating substring has {len(right)} characters, not {len(word)}.")
        if text.find(word, text.find(word) + 1) == -1:
            raise WrongAnswer("The output doesn't occur twice in the string.")


@checker("cses-2129")
def task_assignment(input, output, answer):
    n = input.int()
    costs = [input.ints(n) for _ in range(n)]
    lowest = best(output, answer, "The minimum total cost")
    assignment = pairs(output, n, 1, n)
    check_distinct([employee for employee, task in assignment], "employee")
    check_distinct([task for employee, task in assignment], "task")
    cost = sum(costs[employee - 1][task - 1] for employee, task in assignment)
    if cost != lowest:
        raise WrongAnswer(f"The assignment costs {cost}, not {lowest}.")


@checker("cses-2130")
def distinct_routes_2(input, output, answer):
    n, m, k = input.ints(3)
    teleporters = pairs(input, m)
    lowest = best(output, answer, "The smallest number of coins")
    if lowest != -1:
        coins = read_routes(output, k, n, teleporters)
        if coins != lowest:
            raise WrongAnswer(f"The routes cost {coins} coins, not {lowest}.")


def read_squares(output, rows, columns):
    """Reads a grid in which the chosen squares have an X and counts them in every row and column."""
    n = len(rows)
    grid = [letters(output, n, "X.") for _ in range(n)]
    for what, lines, counts in ("Row", grid, rows), ("Column", zip(*grid), columns):
        for number, (line, count) in enumerate(zip(lines, counts), 1):
            if line.count("X") != count:
                raise WrongAnswer(f"{what} {number} has {line.count('X')} chosen squares instead of {count}.")
    return grid


@checker("cses-2131")
def grid_puzzle_2(input, output, answer):
    n = input.int()
    rows, columns = input.ints(n), input.ints(n)
    coins = input.ints(n * n)
    most = best(output, answer, "The largest number of coins")
    if most != -1:
        chosen = "".join(read_squares(output, rows, columns))
        total = sum(coin for coin, square in zip(coins, chosen) if square == "X")
        if total != most:
            raise WrongAnswer(f"The chosen squares have {total} coins, not {most}.")


@checker("cses-2177")
def strongly_connected_edges(input, output, answer):
    n, m = input.ints(2)
    edges = pairs(input, m)
    if solvable(output, answer):
        check_connected(n, read_directions(output, edges, n))


@checker("cses-2179")
def even_outdegree_edges(input, output, answer):
    n, m = input.ints(2)
    edges = pairs(input, m)
    if solvable(output, answer):
        for node, count in Counter(a for a, b in read_directions(output, edges, n)).items():
            if count % 2 == 1:
                raise WrongAnswer(f"The outdegree of node {node} is {count}.")


@checker("cses-2195")
def convex_hull(input, output, answer):
    k = best(output, answer, "The number of points in the convex hull")
    use(pairs(output, k), pairs(answer, k), "hull point")


@checker("cses-2205")
def gray_code(input, output, answer):
    n = input.int()
    codes = [letters(output, n, "01") for _ in range(2**n)]
    check_distinct(codes, "bit string")
    for a, b in pairwise(codes):
        if (int(a, 2) ^ int(b, 2)).bit_count() != 1:
            raise WrongAnswer(f"{a} and {b} don't differ in exactly one bit.")


@checker("cses-2214")
def inverse_inversions(input, output, answer):
    n, k = input.ints(2)
    count = count_inversions(permutation(output, n))
    if count != k:
        raise WrongAnswer(f"The permutation has {count} inversions, not {k}.")


def count_inversions(numbers):
    """Counts the larger numbers before each number, in blocks because there are up to a million."""
    count = 0
    # For each block of 1000 values an integer whose bits tell which of them came already
    seen = [0] * (len(numbers) // 1000 + 1)
    for chunk in batched(numbers, 1000):
        in_later_blocks = [*accumulate(map(int.bit_count, seen[:0:-1]), initial=0)][::-1]
        blocks = []  # of the numbers in this chunk
        for number in chunk:
            block, place = divmod(number, 1000)
            count += in_later_blocks[block] + len(blocks) - bisect(blocks, block)
            count += (seen[block] >> place).bit_count()
            seen[block] |= 1 << place
            insort(blocks, block)
    return count


@checker("cses-2215")
@each_test_case()
def monotone_subsequences(input, output, answer):
    n, k = input.ints(2)
    if solvable(output, answer):
        answer.ints(n)
        numbers = permutation(output, n)
        longest = max(longest_increasing(numbers), longest_increasing([-number for number in numbers]))
        if longest != k:
            raise WrongAnswer(f"The longest monotone subsequence has {longest} elements, not {k}.")


def longest_increasing(numbers):
    """Returns the length of the longest increasing subsequence."""
    ends = []
    for number in numbers:
        place = bisect_left(ends, number)
        ends[place : place + 1] = [number]
    return len(ends)


@checker("cses-2402")
def two_stacks_sorting(input, output, answer):
    n = input.int()
    numbers = input.ints(n)
    if solvable(output, answer):
        stacks = [math.inf], [math.inf]
        smallest = 1  # that isn't on the output list yet
        for number in numbers:
            stack = stacks[output.int(1, 2) - 1]
            if stack[-1] < number:
                raise WrongAnswer(f"{number} is moved on top of {stack[-1]}, which has to leave first.")
            stack.append(number)
            while smallest in (stacks[0][-1], stacks[1][-1]):
                stacks[smallest == stacks[1][-1]].pop()
                smallest += 1


@checker("cses-2414")
def list_of_sums(input, output, answer):
    n = input.int()
    sums = input.ints(n * (n - 1) // 2)
    use([a + b for a, b in combinations(output.ints(n, 1, 10**9), 2)], sums, "sum")


@checker("cses-2418")
@each_test_case()
def grid_path_construction(input, output, answer):
    n, m, y1, x1, y2, x2 = input.ints(6)
    if says_yes(output, answer):
        answer.word()
        width = m + 1
        path = letters(output, n * m - 1, "UDLR")
        route = walk(fence(["." * m] * n), width, y1 * width + x1 - 1, path)
        if len(set(route)) < n * m:
            raise WrongAnswer("The path visits a square twice.")
        if route[-1] != y2 * width + x2 - 1:
            raise WrongAnswer("The path doesn't end at b.")


@checker("cses-2423")
@each_test_case()
def filling_trominos(input, output, answer):
    n, m = input.ints(2)
    if says_yes(output, answer):
        for _ in range(n):
            answer.word()
        width = m + 1
        squares = fence([letters(output, m, ascii_uppercase) for _ in range(n)])
        same = {  # neighbors with the same letter
            a: [b for b in (a - width, a + width, a - 1, a + 1) if squares[b] == letter]
            for a, letter in enumerate(squares)
            if letter != "#"
        }
        for square, near in same.items():
            # Go to the middle of the tromino. The other two squares are next to it, but not on
            # opposite sides, and they have no other neighbors with the letter.
            middle = near[0] if len(near) == 1 else square
            ends = same[middle]
            if len(ends) != 2 or sum(ends) == 2 * middle or any(len(same[end]) > 1 for end in ends):
                row, column = divmod(square, width)
                raise WrongAnswer(f"Row {row}, column {column + 1} isn't in an L-tromino.")


@checker("cses-2427")
def letter_pair_move_game(input, output, answer):
    input.int()
    boxes = input.word()
    if solvable(output, answer, "-1"):
        for turn in range(1, output.int(0, 1000) + 1):
            after = output.word()
            old, new = boxes.index(".."), after.find("..")
            moved = list(boxes)
            moved[old : old + 2], moved[new : new + 2] = moved[new : new + 2], ".."
            if abs(old - new) < 2 or "".join(moved) != after:
                raise WrongAnswer(f"Turn {turn} isn't a valid move.")
            boxes = after
        if "BA" in boxes.replace(".", ""):
            raise WrongAnswer("At the end there is a B before an A.")


@checker("cses-2430")
def binary_subsequences(input, output, answer):
    n = input.int()
    ends = {"0": 0, "1": 0}  # the number of distinct subsequences that end with 0 and with 1
    for bit in letters(output, len(answer.word()), "01"):
        ends[bit] = ends["0"] + ends["1"] + 1
    if sum(ends.values()) != n:
        raise WrongAnswer(f"The string has {sum(ends.values())} distinct subsequences, not {n}.")


@checker("cses-2432")
def grid_puzzle_1(input, output, answer):
    n = input.int()
    rows, columns = input.ints(n), input.ints(n)
    if solvable(output, answer, "-1"):
        read_squares(output, rows, columns)
