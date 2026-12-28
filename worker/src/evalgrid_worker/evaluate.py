"""Runs one dataset item through a model and scores the output."""

import json
import re
import time
from dataclasses import dataclass

from .backends import BACKENDS
from .errors import PermanentError
from .scorers import SCORERS


@dataclass(frozen=True)
class Evaluation:
    output: str
    score: float
    latency_ms: int


async def evaluate(spec_json: str, payload_json: str) -> Evaluation:
    """The spec looks like {"model": {"backend": "fake"}, "prompt": "Q: {question}", "scorer": "exact"}."""
    spec, item = json.loads(spec_json), json.loads(payload_json)
    try:
        options = spec["model"]
        backend = BACKENDS[options["backend"]]
        scorer = SCORERS[spec["scorer"]]
        prompt = render(spec["prompt"], item)
    except (KeyError, TypeError) as error:
        raise PermanentError(f"bad job spec: {error!r}") from error

    started = time.perf_counter()
    output = await backend(prompt, options)
    latency_ms = round((time.perf_counter() - started) * 1000)

    try:
        score = scorer(output, item)
    except (KeyError, TypeError) as error:
        raise PermanentError(f"cannot score this item: {error!r}") from error
    return Evaluation(output, score, latency_ms)


def render(template: str, item: dict) -> str:
    """Fills {name} from the item. Other braces, such as JSON in a prompt, are left alone."""
    return re.sub(r"\{(\w+)\}", lambda match: str(item[match[1]]), template)
