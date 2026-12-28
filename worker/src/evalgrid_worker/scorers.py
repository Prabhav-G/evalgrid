"""Scorers. Each compares a model's output with the dataset item and returns a score from 0 to 1."""

import re
from decimal import Decimal

from .errors import PermanentError

# The lookbehind keeps the minus in "5-3" from being read as a sign.
NUMBER = re.compile(r"(?<!\d)-?(?:(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?|\.\d+)")


def exact(output: str, item: dict) -> float:
    return float(output.strip() == str(item["answer"]).strip())


def numeric(output: str, item: dict) -> float:
    """Compares final numbers, so "#### 1,200" matches "The answer is $1200.00."."""
    expected = final_number(str(item["answer"]))
    if expected is None:
        raise PermanentError("the item's answer has no number in it")
    return float(final_number(output) == expected)


def final_number(text: str) -> Decimal | None:
    """The number after the last "####", or the last number if there isn't one."""
    text = text.replace("\N{MINUS SIGN}", "-")
    _, marker, marked = text.rpartition("####")
    if marker and (match := NUMBER.search(marked)):
        found = match[0]
    elif numbers := NUMBER.findall(text):
        found = numbers[-1]
    else:
        return None
    return Decimal(found.replace(",", ""))


SCORERS = {"exact": exact, "numeric": numeric}
