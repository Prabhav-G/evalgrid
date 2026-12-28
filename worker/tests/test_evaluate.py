import json

import pytest

from evalgrid_worker.errors import PermanentError
from evalgrid_worker.evaluate import evaluate, render

ITEM = {"question": "6 x 7?", "answer": 42}


def spec(**changes):
    return json.dumps({"model": {"backend": "fake"}, "prompt": "{answer}", "scorer": "exact"} | changes)


async def test_scores_the_output():
    right = await evaluate(spec(prompt=" {answer}\n"), json.dumps(ITEM))
    wrong = await evaluate(spec(prompt="{question}"), json.dumps(ITEM))

    assert (right.output, right.score) == (" 42\n", 1.0)
    assert wrong.score == 0.0


async def test_measures_model_time():
    result = await evaluate(spec(model={"backend": "fake", "delay_ms": 30}), json.dumps(ITEM))

    assert 25 <= result.latency_ms < 1000


@pytest.mark.parametrize(
    "changes",
    [{"model": "fake"}, {"model": {"backend": "nope"}}, {"scorer": "nope"}, {"prompt": "{missing}"}, {"prompt": None}],
)
async def test_a_bad_spec_is_permanent(changes):
    with pytest.raises(PermanentError):
        await evaluate(spec(**changes), json.dumps(ITEM))


async def test_an_item_without_an_answer_is_permanent():
    with pytest.raises(PermanentError):
        await evaluate(spec(prompt="hi"), json.dumps({"question": "?"}))


async def test_a_model_failure_can_be_retried():
    with pytest.raises(RuntimeError):
        await evaluate(spec(model={"backend": "fake", "failure_rate": 1}), json.dumps(ITEM))


def test_render_leaves_other_braces_alone():
    assert render('Reply as {"a": 1}: {question}', ITEM) == 'Reply as {"a": 1}: 6 x 7?'
