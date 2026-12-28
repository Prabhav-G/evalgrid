class PermanentError(Exception):
    """The task can never succeed, for example because its spec is wrong. Don't retry it."""
