"""The online judge of the USACO Guide IDE and USACO Guide's groups.

https://github.com/cpinitiative/online-judge-rust compiles and runs the programs on AWS Lambda. This
app has the tests. It starts one run per test, checks the outputs and streams the results.
"""

import asyncio
import json
import math
import traceback
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from contextlib import contextmanager
from typing import Literal

import httpx2
import modal
from fastapi import FastAPI, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel

import problems
from checkers import check, compared_by
from update import update

EXECUTOR = "https://v3nuswv3poqzw6giv37wmrt6su0krxvt.lambda-url.us-east-1.on.aws"
SHOWN = 10_000  # characters of an input or output; some have millions
runs_at_once = asyncio.Semaphore(100)  # each has its test in memory
# With httpx2's own limit of 100 connections, nobody could compile while 100 programs run.
http = httpx2.AsyncClient(timeout=60, limits=httpx2.Limits(max_connections=None))
checks = ProcessPoolExecutor(4)  # in a thread, a slow check would hold up all other submissions

web_app = FastAPI()
web_app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@web_app.get("/")
def root():
    return PlainTextResponse("Judge OK")


@web_app.get("/problems-with-test-data.json")
def problems_with_test_data():
    return problems.ids_with_test_data()


class Submission(BaseModel, coerce_numbers_to_str=True):
    problem_id: str  # the IDE sends a number
    source_code: str
    compiler_options: str
    language: Literal["cpp", "java21", "py12"]
    allow_stdout: bool = False


@web_app.post("/judge")
def judge(submission: Submission):
    with errors_for_browsers():
        problem, tests = problems.load(submission.problem_id)
    return StreamingResponse(events(submission, problem, tests), media_type="text/event-stream")


@web_app.get("/tests/{problem_id}/{number}")
def show_test(problem_id: str, number: int, full: bool = False):
    with errors_for_browsers():
        problem, tests = problems.load(problem_id)
        if not 1 <= number <= len(tests):
            raise problems.CannotJudge(f"This problem has tests 1 to {len(tests)}.")
        input, answer = tests.read(number - 1)
    end = None if full else SHOWN
    test = {
        "input": {"text": input[:end], "length": len(input)},
        "answer": {"text": answer[:end], "length": len(answer)},
        "compared_by": compared_by(problem.id),
    }
    return JSONResponse(test, headers={"Cache-Control": "max-age=600"})


@contextmanager
def errors_for_browsers():
    """FastAPI's own answer to an exception has no CORS headers, so browsers would hide it."""
    try:
        yield
    except problems.CannotJudge as e:
        raise HTTPException(404, str(e))
    except Exception as e:
        traceback.print_exc()
        raise HTTPException(500, repr(e))


@web_app.exception_handler(RequestValidationError)
def invalid_request(request, error):
    details = "; ".join(f"{e['loc'][-1]}: {e['msg']}" for e in error.errors())
    return JSONResponse({"detail": f"Invalid request: {details}"}, 422)


async def events(submission, problem, tests):
    """Yields a "compile" event, then an "execute" event for each test as soon as it's done."""
    try:
        compiled = await call_executor("/compile", submission.model_dump(exclude={"problem_id", "allow_stdout"}))
        yield f"event: compile\ndata: {json.dumps(compiled['compile_output'])}\n\n"
        executable = compiled["executable"]
        if executable is None:
            return

        # Java's own stack of 1 MB is too small for deep recursion
        executable["run_command"] = executable["run_command"].replace("java ", "java -Xss64m ")
        seconds = math.ceil(problem.time_limit_ms(submission.language) / 1000)  # the executor would round down
        options = {"timeout_ms": seconds * 1000, "file_io_name": problem.file_name}
        runs = [run_test(submission, problem, tests, i, executable, options) for i in range(len(tests))]
        for run in asyncio.as_completed(runs):
            yield f"event: execute\ndata: {json.dumps(await run)}\n\n"
    except Exception as e:
        traceback.print_exc()
        yield f"event: error\ndata: {e!r}\n\n"


async def run_test(submission, problem, tests, i, executable, options):
    try:
        async with runs_at_once:
            input, answer = await asyncio.to_thread(tests.read, i)
            result = await execute(executable, input, options)
            if result["verdict"] == "accepted":
                message = await find_mistake(problem, input, result, answer, submission.allow_stdout)
                if message:
                    result.update(verdict="wrong_answer", message=message)
        for output in ("stdout", "stderr", "file_output"):
            result[output] = result[output] and result[output][:SHOWN]
    except Exception as e:
        traceback.print_exc()
        result = {"internal_error": repr(e), "message": "Something went wrong in the judge. Please try again."}
    return {**result, "test_case": i, "total_test_cases": len(tests)}


async def find_mistake(problem, input, result, answer, allow_stdout):
    """Returns None if the output is right, otherwise a message for the author of the program."""
    global checks
    name = problem.file_name
    if allow_stdout and result["file_output"] is None:
        name = None  # the program hasn't created the file
    output = result["file_output"] if name else result["stdout"]
    if name and not output:
        return f"The file {name}.out is missing or empty. The program has to write its output there, not to stdout."
    pool = checks
    try:
        return await asyncio.get_running_loop().run_in_executor(pool, check, problem.id, input, output, answer)
    except BrokenProcessPool:
        # One process has died, for example for lack of memory. Its pool doesn't accept any more work.
        if checks is pool:
            checks = ProcessPoolExecutor(4)
        raise


async def execute(executable, input, options):
    # The executor accepts 2 MB per request. The program has to fit in too, and in JSON every newline
    # takes two characters.
    if len(input) > 1_000_000:
        upload = await call_executor("/large-input")
        (await http.put(upload["presigned_url"], content=input)).raise_for_status()
        options = {**options, "stdin_id": upload["input_id"]}
    else:
        options = {**options, "stdin": input}
    result = await call_executor("/execute", {"executable": executable, "options": options})
    if result["full_output_url"] and result["verdict"] == "accepted":
        async with http.stream("GET", result["full_output_url"]) as response:
            # The longest right output has 14 MB. If this one is much longer, its beginning will do.
            if int(response.raise_for_status().headers["Content-Length"]) < 30_000_000:
                result = json.loads(await response.aread())
    return result


async def call_executor(path, body=None):
    response = await http.post(EXECUTOR + path, json=body)
    if response.is_error:
        raise RuntimeError(f"The executor answered {response.status_code} to {path}: {response.text[:1000]}")
    return response.json()


app = modal.App(
    "usaco-judge",
    image=modal.Image.debian_slim(python_version="3.14")
    .pip_install_from_requirements("requirements.txt")
    .add_local_python_source("checkers", "problems", "update"),
    volumes={"/data": problems.volume},
)


# In the executor's region. The snapshot makes cold starts faster, and people often submit again within minutes.
@app.function(region="us-east", memory=1024, enable_memory_snapshot=True, scaledown_window=300)
@modal.concurrent(max_inputs=10)
@modal.asgi_app()
def fastapi_app():
    return web_app


@app.function(timeout=6 * 60 * 60)
def update_test_data():
    update()
