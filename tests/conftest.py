import json
import re
import zipfile
from types import SimpleNamespace

import httpx2
import pytest
from fastapi.testclient import TestClient

import judge
import problems


@pytest.fixture
def data(tmp_path, monkeypatch):
    """A folder instead of the Modal volume."""
    data = tmp_path / "data"
    data.mkdir()
    monkeypatch.setattr(problems, "DATA", data)
    monkeypatch.setattr(problems, "volume", SimpleNamespace(reload=lambda: None, commit=lambda: None))
    return data


def write_zip(path, tests, input_name="{}.in", answer_name="{}.out"):
    path.parent.mkdir(exist_ok=True)
    with zipfile.ZipFile(path, "w") as zip:
        for i, (input, answer) in enumerate(tests, 1):
            zip.writestr(input_name.format(i), input)
            zip.writestr(answer_name.format(i), answer)


class FakeJudge:
    """The judge with a fake executor, which runs Python functions instead of programs."""

    def __init__(self, data):
        self.data = data
        self.problems = {}
        self.client = TestClient(judge.web_app)
        self.executions = []  # the options of every run
        self.uploads = {}

    def add(self, number, tests=None, input="stdin", **fields):
        self.problems[number] = {"input": input, **fields}
        if tests:
            self.problems[number]["testData"] = f"https://usaco.org/current/data/{number}.zip"
            write_zip(self.data / "usaco" / f"{number}.zip", tests)
        (self.data / "problems.json").write_text(json.dumps(self.problems))

    def submit(self, problem_id, program=lambda input: "", language="cpp"):
        """Returns the events. The program returns its stdout or parts of the executor's answer."""
        self.program = program
        response = self.client.post(
            "/judge",
            json={"problem_id": problem_id, "source_code": "code", "compiler_options": "-O2", "language": language},
        )
        assert response.status_code == 200, response.text
        events = re.findall(r"event: (\w+)\ndata: (.*)\n\n", response.text)
        assert "".join(f"event: {event}\ndata: {data}\n\n" for event, data in events) == response.text
        return [(event, data if event == "error" else json.loads(data)) for event, data in events]

    def results(self, *args, **kwargs):
        """The results of all tests, in the order of the tests."""
        events = self.submit(*args, **kwargs)
        assert [event for event, _ in events] == ["compile"] + ["execute"] * (len(events) - 1)
        return sorted((result for _, result in events[1:]), key=lambda result: result["test_case"])

    def answer(self, request):
        if request.method == "PUT":
            self.uploads[request.url.path] = request.content.decode()
            return httpx2.Response(200)
        if request.method == "GET":
            return httpx2.Response(200, json=self.full_output)
        if request.url.path == "/large-input":
            return httpx2.Response(200, json={"presigned_url": "https://s3/upload", "input_id": "upload"})
        if len(request.content) > 2 * 1024 * 1024:
            return httpx2.Response(413, text="length limit exceeded")
        body = json.loads(request.content)
        if request.url.path == "/compile":
            return self.compile(body)

        self.run_command = body["executable"]["run_command"]
        options = body["options"]
        self.executions.append(options)
        input = options["stdin"] if "stdin" in options else self.uploads["/upload"]
        output = self.program(input)
        if isinstance(output, httpx2.Response):
            return output
        result = {"stdout": "", "file_output": None, "stderr": "", "verdict": "accepted", "full_output_url": None}
        return httpx2.Response(200, json=result | (output if isinstance(output, dict) else {"stdout": output}))

    def compile(self, body):
        assert body == {"source_code": "code", "compiler_options": "-O2", "language": body["language"]}
        run_command = {"cpp": "./program", "java21": "java Main", "py12": "python3.12 program.py"}[body["language"]]
        executable = {"files": "...", "run_command": run_command}
        return httpx2.Response(200, json={"executable": executable, "compile_output": {"exit_code": 0}})


@pytest.fixture
def fake_judge(data, monkeypatch):
    fake = FakeJudge(data)
    monkeypatch.setattr(judge, "http", httpx2.AsyncClient(transport=httpx2.MockTransport(fake.answer)))
    return fake
