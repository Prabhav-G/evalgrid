# Results

## GSM8K on a small local model, with a worker crash

27 December 2026. All 1,319 GSM8K test questions, run on `qwen2.5:1.5b`. One of the four workers was killed with `kill -9` after 301 results.

| | |
|---|---|
| Questions with exactly one recorded result | 1,319 of 1,319 |
| Tasks held by the killed worker | 2, both finished by another worker on their second attempt |
| Failed tasks | 0 |
| Accuracy | 910 of 1,319 = 69.0% (95% confidence interval 66.4% to 71.4%) |
| Time | 33 minutes, about 40 questions a minute |
| Model time per question | median 9.2 s, 95th percentile 15.3 s |

**Setup:** MacBook Air M3 with 24 GB of memory, Ollama 0.40.26 answering 4 questions at once, 4 workers with 2 slots each, temperature 0, at most 512 output tokens.

### How to read this

- **It is not a scaling result.** The workers shared one laptop and one model server, and other work was running on the laptop at the same time. Model time includes waiting for a free place on the server.
- **The accuracy is slightly low.** Half the outputs left out the `####` marker the prompt asks for, so the scorer used the last number instead. That marked at least 17 correct answers wrong, such as "Clyde will pay $12.00 for 5 apples and 5 oranges", which is up to 1.3 points. Outputs marked correct were only spot-checked.
- **It is specific to this prompt and scorer.** Don't compare it with published scores that used a different prompt.

### Reproduce it

Follow "Evaluate a real model" in the [README](../README.md), start four workers with `--slots 2`, leave out `--limit`, and kill one worker partway through.
