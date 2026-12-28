"""Evaluates a model on GSM8K, a set of 1,319 grade school math questions, and prints the score.

    uv run --project worker python examples/gsm8k.py --model qwen2.5:1.5b --limit 100

The workers must be able to reach a server that has the model. See the README.
"""

import argparse
import hashlib
import json
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

# Pinned, so that scores from different days come from the same questions.
DATASET_URL = (
    "https://raw.githubusercontent.com/openai/grade-school-math/"
    "3101c7d5072418e28b9008a6636bde82a006892c/grade_school_math/data/test.jsonl"
)
DATASET_SHA256 = "3730d312f6e3440559ace48831e51066acaca737f6eabec99bccb9e4b3c39d14"
DATASET = Path(__file__).resolve().parent.parent / "data/gsm8k-test.jsonl"

PROMPT = """{question}

Think step by step. Then give the final answer on its own line as "#### " followed by just the number."""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--model", required=True, help="the model's name on the model server")
    parser.add_argument("--limit", type=int, default=1319, help="how many questions to use, from the start")
    parser.add_argument("--api", default="http://localhost:8080", help="coordinator address (default: %(default)s)")
    args = parser.parse_args()

    items = [json.loads(line) for line in load_dataset().splitlines()][: args.limit]
    spec = {"model": {"backend": "chat", "name": args.model}, "prompt": PROMPT, "scorer": "numeric"}
    started = time.monotonic()
    job = call(f"{args.api}/jobs", {"spec": spec, "items": items}, key=str(uuid.uuid4()))["job"]
    print(f"job {job['id']}: {len(items)} questions", flush=True)

    while True:
        try:
            progress = call(f"{args.api}/jobs/{job['id']}")
        except urllib.error.URLError as error:
            print(f"coordinator unreachable, still waiting: {error.reason}", flush=True)
            time.sleep(5)
            continue
        tasks = progress["tasks"]
        if progress["job"]["state"] != "RUNNING":
            break
        print(f"{tasks['succeeded']} done, {tasks['running']} running, {tasks['pending']} waiting", flush=True)
        time.sleep(5)

    minutes = (time.monotonic() - started) / 60
    print(f"{progress['job']['state']} in {minutes:.1f} min: {tasks['succeeded']} scored, {tasks['dead']} failed")
    if tasks["succeeded"]:
        correct = round(progress["meanScore"] * tasks["succeeded"])
        # Questions that failed count as wrong, so failures can't raise the score.
        print(f"accuracy: {correct}/{len(items)} = {correct / len(items):.1%}")


def load_dataset() -> str:
    if not DATASET.exists():
        with urllib.request.urlopen(DATASET_URL, timeout=60) as response:
            content = response.read()
        DATASET.parent.mkdir(exist_ok=True)
        DATASET.write_bytes(content)
    content = DATASET.read_bytes()
    if hashlib.sha256(content).hexdigest() != DATASET_SHA256:
        raise SystemExit(f"{DATASET} is not the expected dataset. Delete it and try again.")
    return content.decode()


def call(url: str, body: dict | None = None, key: str = "") -> dict:
    data = json.dumps(body).encode() if body else None
    headers = {"Content-Type": "application/json", "Idempotency-Key": key}
    with urllib.request.urlopen(urllib.request.Request(url, data, headers), timeout=30) as response:
        return json.load(response)


if __name__ == "__main__":
    main()
