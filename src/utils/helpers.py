"""
Backward-compatible re-exports from the focused utility submodules.

Prefer importing directly from the specific module in new code:

- ``from src.utils.chunks import chunk_list``
- ``from src.utils.dataframe import records_to_dataframe``
- ``from src.utils.timer import Timer, format_duration``
"""

from .chunks import chunk_list
from .dataframe import records_to_dataframe
from .timer import Timer, format_duration

__all__ = [
    "chunk_list",
    "records_to_dataframe",
    "Timer",
    "format_duration",
]
