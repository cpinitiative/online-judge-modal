"""Gets problems.json from GitHub and new test data from usaco.org.

usaco.org is a small site. We ask only for tests that are missing or may have been corrected, one at
a time with a pause before each. The first refusal or other problem with the site ends the update.
"""

import os
import time
from email.utils import formatdate, parsedate_to_datetime

import httpx2

import problems

PROBLEMS_URL = "https://raw.githubusercontent.com/cpinitiative/usaco-problems/main/problems.json"
TEST_DATA_URL = "https://usaco.org/current/data/"
TWO_MONTHS = 60 * 24 * 60 * 60  # seconds
SEASON = 39  # problems


def update():
    with httpx2.Client(headers={"User-Agent": "test-data-scraper/1.0"}, timeout=120) as client:
        response = client.get(PROBLEMS_URL).raise_for_status()
        names = [problem["testData"] for problem in response.json().values() if "testData" in problem]
        if not names:
            raise RuntimeError("problems.json has no test data")
        save(problems.DATA / "problems.json", response.content)

        for i, name in enumerate(reversed(names)):  # the newest first
            path = problems.DATA / "usaco" / name
            if path.exists():
                # USACO sometimes corrects tests in the weeks after a contest. The dates alone don't
                # tell which contests are recent: on 2026-05-18 all files on the site got a new one.
                recent = i < SEASON and time.time() - path.stat().st_mtime < TWO_MONTHS
                if not recent:
                    continue
            time.sleep(1)
            download(client, TEST_DATA_URL + name, path)


def download(client, url, path):
    """Gets a zip if it's new or has changed since the last time."""
    headers = {"If-Modified-Since": formatdate(path.stat().st_mtime, usegmt=True)} if path.exists() else {}
    response = client.get(url, headers=headers)
    print(response.status_code, url)
    if response.status_code in (304, 404):
        return
    if response.status_code != 200:
        raise RuntimeError(f"The update stops because usaco.org answered {response.status_code} to {url}")

    try:
        tests = problems.Tests(response.content)
        if len(tests) == 0:
            raise ValueError("no tests")
        for i in range(len(tests)):
            tests.read(i)  # fails if the zip is damaged or an answer is missing
    except Exception as e:
        print(f"The zip is broken: {e!r}")
    else:
        save(path, response.content, parsedate_to_datetime(response.headers["Last-Modified"]).timestamp())


def save(path, content, modified=None):
    """Replaces the file in one step, so that nobody sees half of it."""
    path.parent.mkdir(exist_ok=True)
    part = path.with_suffix(".part")
    part.write_bytes(content)
    if modified:
        os.utime(part, (modified, modified))
    problems.volume.commit()  # otherwise other containers can see an empty file for a while
    part.replace(path)
