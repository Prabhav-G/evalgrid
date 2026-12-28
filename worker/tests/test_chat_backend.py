import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx
import pytest

from evalgrid_worker.backends import chat
from evalgrid_worker.errors import PermanentError

OPTIONS = {"backend": "chat", "name": "tiny"}


@pytest.fixture
def model_server(monkeypatch):
    """A model server that records requests and gives whatever reply the test sets."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            server.requests.append((self.path, dict(self.headers), json.loads(body)))
            status, reply = server.reply
            self.send_response(status)
            self.end_headers()
            self.wfile.write(json.dumps(reply).encode())

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.requests = []
    server.reply = (200, {"choices": [{"message": {"content": "#### 42"}}]})
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("EVALGRID_MODEL_URL", f"http://127.0.0.1:{server.server_port}/v1")
    monkeypatch.delenv("EVALGRID_MODEL_KEY", raising=False)
    yield server
    server.shutdown()
    server.server_close()


async def test_sends_the_prompt_and_returns_the_reply(model_server, monkeypatch):
    monkeypatch.setenv("EVALGRID_MODEL_KEY", "test-key")

    assert await chat("6 x 7?", OPTIONS) == "#### 42"

    path, headers, body = model_server.requests[0]
    assert path == "/v1/chat/completions"
    assert headers["Authorization"] == "Bearer test-key"
    assert body["model"] == "tiny"
    assert body["messages"] == [{"role": "user", "content": "6 x 7?"}]
    assert body["temperature"] == 0


async def test_a_missing_model_is_permanent(model_server):
    model_server.reply = (404, {"error": "model not found"})
    with pytest.raises(PermanentError, match="model not found"):
        await chat("hi", OPTIONS)
    with pytest.raises(PermanentError, match="name"):
        await chat("hi", {"backend": "chat"})


@pytest.mark.parametrize("status", [429, 500, 503])
async def test_a_busy_or_broken_server_can_be_retried(model_server, status):
    model_server.reply = (status, {})
    with pytest.raises(httpx.HTTPStatusError):
        await chat("hi", OPTIONS)


async def test_an_unreachable_server_can_be_retried(monkeypatch):
    monkeypatch.setenv("EVALGRID_MODEL_URL", "http://127.0.0.1:1/v1")
    with pytest.raises(httpx.ConnectError):
        await chat("hi", OPTIONS)
