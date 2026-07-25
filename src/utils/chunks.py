"""Chunking utilities for batching large iterables."""

from typing import Generator, List, TypeVar


T = TypeVar("T")


def chunk_list(lst: List[T], chunk_size: int) -> Generator[List[T], None, None]:
    """
    Yield successive non-overlapping chunks of ``chunk_size`` from ``lst``.

    Args:
        lst:        The list to split into chunks.
        chunk_size: Maximum number of elements per chunk.  Must be > 0.

    Yields:
        Successive sub-lists of at most ``chunk_size`` elements.

    Example::

        from src.utils.chunks import chunk_list

        for batch in chunk_list(records, 10_000):
            loader.insert_batch(batch)
    """
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size!r}.")
    for i in range(0, len(lst), chunk_size):
        yield lst[i : i + chunk_size]
