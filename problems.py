"""The problems and their tests, as stored in the Modal volume judge-test-data:

problems.json       from https://github.com/cpinitiative/usaco-problems
usaco/<name>.zip    named like on usaco.org
cses/<number>.zip
"""

import io
import json
import re
import threading
import zipfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import modal

volume = modal.Volume.from_name("judge-test-data", create_if_missing=True, version=2)
lock = threading.Lock()
DATA = Path("/data")
ONLY_A_FUNCTION = (
    "We can't judge this problem: you write only a function, and USACO hasn't published the program that calls it."
)
NOT_JUDGED = {
    "usaco-552": "We can't judge interactive problems.",
    "usaco-841": ONLY_A_FUNCTION,
    "usaco-948": ONLY_A_FUNCTION,
}
# USACO's own solutions and the Guide's in C++ have to pass, but some take longer on the executor than
# the statement allows, or nearly as long. The comments have the times that we measured there.
TIME_LIMITS_MS = {
    ("usaco-1019", "cpp"): 4000,  # 2.9 s
    ("usaco-1327", "py12"): 15_000,  # from the statement, which gives only Python more time
    ("usaco-1377", "cpp"): 4000,  # 1.9 s, Java 5.3 s
    ("usaco-1378", "py12"): 20_000,  # 15.4 s
    ("usaco-1423", "py12"): 12_000,  # 8.3 s
    ("usaco-1430", "cpp"): 6000,  # 4.0 s
    ("usaco-1447", "py12"): 6000,  # 3.6 s
    ("usaco-1495", "py12"): 12_000,  # 8.4 s
    ("usaco-1498", "cpp"): 4000,  # 2.4 s
    ("usaco-1515", "py12"): 15_000,  # 9.9 s
    ("usaco-1517", "py12"): 6000,  # 4.2 s
    ("usaco-1564", "cpp"): 4000,  # 2.1 s
    ("usaco-1596", "cpp"): 3000,  # 1.9 s
}


class CannotJudge(Exception):
    """The message tells the user why."""


@dataclass
class Problem:
    id: str
    zip: Path | None
    cpp_limit_ms: int
    file_name: str | None  # "cowdating" if programs read cowdating.in and write cowdating.out

    def time_limit_ms(self, language):
        """On usaco.org, Java and Python get twice as long as C++. CSES has one limit for all languages."""
        cpp = TIME_LIMITS_MS.get((self.id, "cpp"), self.cpp_limit_ms)
        limit = cpp if language == "cpp" or self.id.startswith("cses-") else 2 * cpp
        return TIME_LIMITS_MS.get((self.id, language), limit)


class Tests:
    """The tests in a zip: 1.in and 1.out, 2.in and 2.out, ... or in some old ones I.1 and O.1, ..."""

    def __init__(self, data):
        self.zip = zipfile.ZipFile(io.BytesIO(data))
        inputs = [name for name in self.zip.namelist() if re.fullmatch(r"\d+\.in|I\.\d+", name)]
        self.inputs = sorted(inputs, key=lambda name: int(name.strip(".inI")))

    def __len__(self):
        return len(self.inputs)

    def read(self, i):
        """Returns the input and the official answer."""
        name = self.inputs[i]
        input = self.zip.read(name)
        answer = self.zip.read(name.replace("in", "out").replace("I", "O"))
        return input.decode(), answer.decode()


def load(problem_id):
    """Returns the problem and its tests. The id is like 1251, usaco-1251 or cses-1164."""
    if problem_id.isdigit():
        problem_id = f"usaco-{problem_id}"
    with latest_data():
        problem = read_problems().get(problem_id)
        if problem is None:
            raise CannotJudge("Problem not found")
        if problem.id in NOT_JUDGED:
            raise CannotJudge(NOT_JUDGED[problem.id])
        if problem.zip is None or not problem.zip.exists():
            raise CannotJudge("We don't have test data for this problem yet.")
        return problem, Tests(problem.zip.read_bytes())


def ids_with_test_data():
    with latest_data():
        zips = set(DATA.glob("*/*.zip"))
        return [id for id, problem in read_problems().items() if problem.zip in zips and id not in NOT_JUDGED]


@contextmanager
def latest_data():
    """Containers see updates only after a reload, and must not read any files during one."""
    with lock:
        volume.reload()
        yield


def read_problems():
    problems = {}
    for number, problem in json.loads((DATA / "problems.json").read_text()).items():
        id = f"usaco-{number}"
        zip = DATA / "usaco" / problem["testData"].rsplit("/")[-1] if "testData" in problem else None
        file = re.match(r"(\w+)\.in", problem["input"])
        problems[id] = Problem(id, zip, problem.get("timeLimitMs", 2000), file and file[1])
    for zip in sorted(DATA.glob("cses/*.zip")):
        id = f"cses-{zip.stem}"
        # CSES gives 1 s, but the Guide's solutions for 1160, 1188 and 1749 take up to 1.6 s on the executor.
        problems[id] = Problem(id, zip, cpp_limit_ms=2000, file_name=None)
    return problems
