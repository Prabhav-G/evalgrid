"""Scorers. Each compares a model's output with the dataset item and returns a score from 0 to 1."""


def exact(output: str, item: dict) -> float:
    return float(output.strip() == str(item["answer"]).strip())


SCORERS = {"exact": exact}
