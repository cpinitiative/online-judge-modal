import functools
import json
import time
from email.utils import formatdate, parsedate_to_datetime

import httpx2
import pytest

import problems
import update
from conftest import write_zip


def days_ago(days):
    return formatdate(time.time() - days * 24 * 60 * 60, usegmt=True)


class FakeSites:
    """GitHub with a problems.json and usaco.org with the zips it links to."""

    def __init__(self, tmp_path):
        self.tmp_path = tmp_path
        self.zips = {}  # name -> (content, Last-Modified), or anything else to answer or raise
        self.requests = []  # to usaco.org

    def add(self, name, answer="42", modified=days_ago(10)):
        path = self.tmp_path / "site" / name
        write_zip(path, [("6 7", answer)])
        self.zips[name] = path.read_bytes(), modified

    def answer(self, request):
        assert request.headers["User-Agent"] == "test-data-scraper/1.0"
        if request.url.host == "raw.githubusercontent.com":
            problems = {i: {"testData": f"https://usaco.org/current/data/{name}"} for i, name in enumerate(self.zips)}
            return httpx2.Response(200, json=problems | {"999": {"title": "has no test data"}})

        assert request.url.host == "usaco.org"
        name = request.url.path.removeprefix("/current/data/")
        self.requests.append(name)
        zip = self.zips[name]
        if isinstance(zip, Exception):
            raise zip
        if isinstance(zip, int):
            return httpx2.Response(zip)
        content, modified = zip
        since = request.headers.get("If-Modified-Since")
        if since and parsedate_to_datetime(since) >= parsedate_to_datetime(modified):
            return httpx2.Response(304)
        return httpx2.Response(200, content=content, headers={"Last-Modified": modified})


@pytest.fixture
def pauses(monkeypatch):
    pauses = []
    monkeypatch.setattr(update.time, "sleep", pauses.append)
    return pauses


@pytest.fixture
def sites(tmp_path, data, pauses, monkeypatch):
    sites = FakeSites(tmp_path)
    client = functools.partial(httpx2.Client, transport=httpx2.MockTransport(sites.answer))
    monkeypatch.setattr(update.httpx2, "Client", client)
    return sites


def stored(data):
    return {path.name: path.read_bytes() for path in (data / "usaco").iterdir()}


def test_first_update_gets_everything(sites, data, pauses):
    sites.add("a.zip")
    sites.add("b.zip")
    update.update()
    assert sites.requests == ["b.zip", "a.zip"]  # newest first
    assert stored(data) == {"a.zip": sites.zips["a.zip"][0], "b.zip": sites.zips["b.zip"][0]}
    assert len(json.loads((data / "problems.json").read_text())) == 3
    assert len(pauses) == 2 and min(pauses) >= 1


def test_list_without_test_data_does_not_replace_a_good_one(sites, data):
    sites.add("a.zip")
    update.update()
    before = (data / "problems.json").read_text()
    sites.zips.clear()
    with pytest.raises(RuntimeError):
        update.update()
    assert (data / "problems.json").read_text() == before


def test_corrected_tests_replace_the_old_ones(sites, data):
    sites.add("a.zip")
    sites.add("b.zip")
    update.update()
    sites.add("a.zip", answer="43", modified=days_ago(1))
    before = stored(data)
    update.update()
    assert stored(data) == before | {"a.zip": sites.zips["a.zip"][0]}


def test_asks_again_only_for_recent_tests(sites):
    sites.add("old.zip", modified=days_ago(100))
    sites.add("recent.zip")
    update.update()
    sites.requests.clear()
    update.update()
    assert sites.requests == ["recent.zip"]


def test_asks_again_for_one_season_at_most(sites):
    for i in range(50):
        sites.add(f"{i}.zip")
    update.update()
    sites.requests.clear()
    update.update()
    assert sites.requests == [f"{i}.zip" for i in range(49, 10, -1)]


def test_files_are_committed_before_they_get_their_name(sites, data, monkeypatch):
    sites.add("a.zip")
    committed = []
    monkeypatch.setattr(problems.volume, "commit", lambda: committed.append({path.name for path in data.rglob("*.*")}))
    update.update()
    assert committed == [{"problems.part"}, {"problems.json", "a.part"}]


@pytest.mark.parametrize("problem", [403, 429, 302, 503, httpx2.ReadTimeout("slow"), httpx2.ConnectError("down")])
def test_stops_when_the_site_refuses_or_has_a_problem(sites, data, problem):
    for name in ["a.zip", "b.zip", "c.zip"]:
        sites.add(name)
    sites.zips["b.zip"] = problem
    with pytest.raises((RuntimeError, httpx2.TransportError)):
        update.update()
    assert sites.requests == ["c.zip", "b.zip"]
    assert stored(data).keys() == {"c.zip"}


def broken_zips(tmp_path):
    write_zip(tmp_path / "good.zip", [("6 7" * 1000, "42" * 1000)])
    good = (tmp_path / "good.zip").read_bytes()
    write_zip(tmp_path / "without_answers.zip", [("6 7", "42")], answer_name="{}.answer")
    write_zip(tmp_path / "without_tests.zip", [])
    return {
        "not a zip": b"<html>Error</html>",
        "cut off": good[:-100],
        "damaged": good[:1000] + b"?" + good[1001:],
        "without answers": (tmp_path / "without_answers.zip").read_bytes(),
        "without tests": (tmp_path / "without_tests.zip").read_bytes(),
    }


@pytest.mark.parametrize("kind", ["not a zip", "cut off", "damaged", "without answers", "without tests"])
def test_broken_zip_does_not_replace_a_good_one(sites, data, tmp_path, kind):
    for name in ["a.zip", "b.zip", "c.zip"]:
        sites.add(name)
    update.update()
    before = stored(data)
    sites.zips["b.zip"] = broken_zips(tmp_path)[kind], days_ago(1)
    sites.add("a.zip", answer="43", modified=days_ago(1))
    update.update()
    assert stored(data) == before | {"a.zip": sites.zips["a.zip"][0]}


def test_missing_and_broken_zips_do_not_block_the_others(sites, data, tmp_path):
    sites.add("good.zip")
    sites.zips["missing.zip"] = 404
    for kind, content in broken_zips(tmp_path).items():
        sites.zips[f"{kind}.zip"] = content, days_ago(1)
    update.update()
    assert stored(data).keys() == {"good.zip"}
