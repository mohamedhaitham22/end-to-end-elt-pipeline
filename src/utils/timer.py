"""Timer utilities for measuring and reporting execution durations."""

import time


def format_duration(seconds: float) -> str:
    """
    Format a duration in seconds into a human-readable string.

    Args:
        seconds: Duration in seconds (may be fractional).

    Returns:
        Human-readable string, e.g. ``"45.30s"``, ``"2m 5s"``, ``"1h 2m 5s"``.

    Examples::

        format_duration(45.3)    # "45.30s"
        format_duration(125.0)   # "2m 5s"
        format_duration(3725.0)  # "1h 2m 5s"
    """
    if seconds < 60:
        return f"{seconds:.2f}s"
    minutes, secs = divmod(int(seconds), 60)
    if minutes < 60:
        return f"{minutes}m {secs}s"
    hours, mins = divmod(minutes, 60)
    return f"{hours}h {mins}m {secs}s"


class Timer:
    """
    Context manager for measuring elapsed wall-clock time.

    Attributes:
        elapsed (float):     Elapsed time in seconds (set on ``__exit__``).
        elapsed_str (str):   Human-readable elapsed time (set on ``__exit__``).

    Example::

        with Timer() as t:
            do_something()
        print(f"Completed in {t.elapsed_str}")
    """

    def __enter__(self) -> "Timer":
        self._start: float = time.perf_counter()
        return self

    def __exit__(self, *_: object) -> None:
        self.elapsed: float = time.perf_counter() - self._start
        self.elapsed_str: str = format_duration(self.elapsed)
