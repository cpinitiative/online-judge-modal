# Probgate Data

Below are the details of the probgate data scraped within the usaco-problems Modal volume.

## usaco_to_probgate_mapping.json

Maps USACO problem IDs to Probgate problem IDs. Structured as a JSON with values like "1491": "2161" meaning USACO 1491 is Probgate 2161

## contests.json

List of the contests scraped, each with its month, year, division, and the Probgate ID and name of its problems.

## problems/\<id\>/config.json

`<id>` is the Probgate ID. All file paths are relative to the problem's folder.

- `uid`: unique ID for the problem, separate from the Probgate ID
- `shortname`: short name, also used for file IO (`maxflow` means `maxflow.in` and `maxflow.out`)
- `display_name`: full name of the problem
- `time_limit_ms`: time limit for each test in milliseconds
- `mem_limit_mb`: memory limit in MB
- `source_limit_bytes`: max size of the submitted code in bytes
- `author`: who wrote the problem
- `grader`: path to the grader, only there if the problem has one
- `grader_args`: probably extra arguments for the grader?
- `allow_shortcircuit`: not sure?
- `default_fileio`: whether the problem uses file IO by default instead of stdin/stdout
- `statements`: paths to the problem statement files, grouped by language (`en` is English)
  ```json
  {"en": {"markup": "statements/en/statement.markup", "html": "statements/en/statement.html"}}
  ```
- `analyses`: same as `statements` but for the editorial
- `tests`: list of tests, each with an `input` path, an `output` path (the expected output), and `example` boolean for whether it's a sample
- `validator`: program that checks if a test input is valid. `file` is its path, `lang` is its language, and `usage` seems to just be empty
  ```json
  {"name": "validator.cc", "lang": "C++17", "usage": "", "file": "validator.cc"}
  ```
- `solutions`: list of solutions, each with its path, language, whether it uses file IO, and `type` (`Correct`, `Wrong` or `TLE`).
- `submissions`: list of old submissions, same as `solutions` but without `type`, not always there
- `generators`: list of programs that generate tests, not always there

## Grader

Used for problems with multiple valid answers. It reads the files `input`, `output` (from the contestant) and `answer` (expected output) from the folder it runs in, then prints `A` if the output is correct or `W` if it's wrong.
