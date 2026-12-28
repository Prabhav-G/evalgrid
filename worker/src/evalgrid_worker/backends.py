"""Model backends. Each takes a prompt and the job's model options, and returns the model's output.

Raise PermanentError if trying again can't help. Any other exception means the task is retried.
"""

import asyncio
import os
import random

import httpx

from .errors import PermanentError

# Client errors that can still go away: timeout, conflict and rate limit.
RETRYABLE_CLIENT_ERRORS = {408, 409, 429}


async def fake(prompt: str, options: dict) -> str:
    """Echoes the prompt after a fixed delay. Used to test the system without a real model."""
    await asyncio.sleep(options.get("delay_ms", 0) / 1000)
    if random.random() < options.get("failure_rate", 0):
        raise RuntimeError("simulated model failure")
    if "fail_on" in options and options["fail_on"] in prompt:
        raise RuntimeError("simulated failure on this prompt")
    return prompt


async def chat(prompt: str, options: dict) -> str:
    """Calls any server with an OpenAI-style chat API, such as Ollama or vLLM.

    The server is chosen by the worker's environment, never by the job. Otherwise anyone who can
    submit a job could make workers send requests, and the API key, to any address.
    """
    if "name" not in options:
        raise PermanentError("spec.model.name is required for the chat backend")
    url = os.environ.get("EVALGRID_MODEL_URL", "http://localhost:11434/v1")
    key = os.environ.get("EVALGRID_MODEL_KEY")
    request = {
        "model": options["name"],
        "messages": [{"role": "user", "content": prompt}],
        "temperature": options.get("temperature", 0),
        "max_tokens": options.get("max_tokens", 512),
        "seed": options.get("seed", 0),
    }
    # Generous, because a busy server may queue the request before it starts.
    async with httpx.AsyncClient(timeout=300) as client:
        response = await client.post(
            f"{url}/chat/completions", json=request, headers={"Authorization": f"Bearer {key}"} if key else {}
        )
    if response.is_client_error and response.status_code not in RETRYABLE_CLIENT_ERRORS:
        raise PermanentError(f"model server refused the request: {response.status_code} {response.text[:500]}")
    response.raise_for_status()
    return response.json()["choices"][0]["message"]["content"] or ""


BACKENDS = {"fake": fake, "chat": chat}
