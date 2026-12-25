# Online Judge (Modal)

The judge behind the [USACO Guide IDE](https://ide.usaco.guide/). It runs programs on the official tests of USACO and CSES problems.

## How it works

- `judge.py`: the web API and the Modal app. [online-judge-rust](https://github.com/cpinitiative/online-judge-rust) compiles and runs the programs on AWS Lambda. This app sends it one request per test, checks the outputs, and streams the results.
- `checkers/`: decides whether an output is right.
- `problems.py`: finds the problems and their tests in the Modal volume `judge-test-data`.
- `update.py`: gets new problems and tests.

`POST /judge` takes a JSON object with

- `problem_id`: `1251` or `usaco-1251` for USACO, `cses-1068` for CSES
- `source_code`
- `compiler_options`
- `language`: `cpp`, `java21` or `py12`

and answers with server-sent events: `compile`, then `execute` for each test as soon as it's done. A wrong answer has a `message` that says what is wrong. If something breaks, there is an `error` event. `GET /problems-with-test-data.json` lists the problems that can be judged.

`GET /tests/1251/3` returns the `input` and the official `answer` of a problem's third test, each with its `text` and the `length` of the whole text. The texts are cut after 10,000 characters, like the outputs in the events, unless you add `?full=true`. `compared_by` is `lines`, `words` or, if other answers can be right too, `checker`.

USACO problems have a time limit of 2 seconds unless the statement names another one, and twice as long for Java and Python. CSES problems have 2 seconds in all languages: CSES gives them 1 second, but on AWS some of the Guide's solutions take longer. For the same reason, a table in `problems.py` has longer limits for some USACO problems.

USACO problems from before December 2020 use files: only what the program writes to the output file counts, not what it prints.

## Development

You need Python 3.12 or newer.

```bash
pip install -r requirements-dev.txt
pytest
```

The judge runs in the Modal workspace `cpinitiative`, in the environment `claude`. To deploy it:

```bash
modal profile activate cpinitiative
modal deploy --env claude judge.py
```

## After a contest

1. Wait until [usaco-problems](https://github.com/cpinitiative/usaco-problems) has the new problems.
2. Get the new problems and their tests, also with the profile `cpinitiative`:

   ```bash
   modal run --env claude --detach judge.py::update_test_data
   ```

   This downloads tests that are missing and asks whether USACO has corrected those from the last two months. usaco.org is a small site, so please don't make it ask more often or faster.

   If usaco.org refuses a request, the update stops with an error, and the judge goes on with the tests it has. Then download the zips in a browser, from the results page of the contest, into an empty folder and copy them into the volume:

   ```bash
   modal volume put --env claude --force judge-test-data <folder> usaco
   ```

3. Look for statements that say that *any* solution will be accepted. These problems need a checker, otherwise the judge rejects right programs that find another solution than USACO's. [`checkers/__init__.py`](checkers/__init__.py) explains how to write one. Then deploy the judge again.

The tests of CSES problems don't change. They were copied once, from the old judge's S3 bucket `cpi-onlinejudge` to `cses/<number>.zip` in the volume.

## Thanks

Several ideas in this judge come from

- [suryar113](https://github.com/suryar113): [more time for Java and Python](https://github.com/cpinitiative/online-judge-modal/pull/19), [grading only the output file](https://github.com/cpinitiative/online-judge-modal/pull/20) in problems that have one, [ignoring whitespace at the end of lines](https://github.com/cpinitiative/online-judge-modal/pull/18), [readable errors for invalid requests](https://github.com/cpinitiative/online-judge-modal/pull/21), and [many of the tests](https://github.com/cpinitiative/online-judge-modal/pull/22)
- [aunncodes](https://github.com/aunncodes): [checkers for problems with several right answers](https://github.com/cpinitiative/online-judge-modal/pull/23), and the [report](https://github.com/cpinitiative/online-judge-modal/issues/14) that the judge accepted answers on the screen where USACO wants a file
