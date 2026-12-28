import pytest

from evalgrid_worker.errors import PermanentError
from evalgrid_worker.scorers import numeric


@pytest.mark.parametrize(
    ("output", "answer", "score"),
    [
        ("6 x 3 = 18\n#### 18", "She has 6 x 3 = 18.\n#### 18", 1),
        ("The answer is $1200.00.", "#### 1,200", 1),
        ("#### 18 (that is 3 boxes of 6)", "#### 18", 1),
        ("The answer is \\boxed{-4}", "-4", 1),
        ("so 10-3", "3", 1),
        ("#### unclear, maybe 7", "7", 1),
        ("#### 19", "#### 18", 0),
        ("1234567", "1,234,567", 1),
        ("#### .5", "0.5", 1),
        ("#### -.5", "-0.5", 1),
        ("#### \N{MINUS SIGN}5", "-5", 1),
        ("It costs $12.", "12", 1),
        ("no idea", "18", 0),
        ("", "18", 0),
    ],
)
def test_numeric(output, answer, score):
    assert numeric(output, {"answer": answer}) == score


def test_an_answer_without_a_number_is_permanent():
    with pytest.raises(PermanentError):
        numeric("18", {"answer": "eighteen"})
