"""Model backends. Each takes a prompt and the job's model options, and returns the model's output.

Raise PermanentError if trying again can't help. Any other exception means the task is retried.
"""

import asyncio
import random


async def fake(prompt: str, options: dict) -> str:
    """Echoes the prompt after a fixed delay. Used to test the system without a real model."""
    await asyncio.sleep(options.get("delay_ms", 0) / 1000)
    if random.random() < options.get("failure_rate", 0):
        raise RuntimeError("simulated model failure")
    return prompt


BACKENDS = {"fake": fake}
