from abc import ABC, abstractmethod
from typing import Dict, List


class BaseExtractor(ABC):
    """
    Abstract base class for all data extractors.

    Every concrete extractor must implement:
    - ``extract()``: return validated records grouped by table name.
    - ``close()``:  release any open connections / resources.
    """

    @abstractmethod
    def extract(self) -> Dict[str, List[dict]]:
        """
        Extract data from the source system.

        Returns:
            A dict mapping table names to lists of validated row dicts,
            e.g. ``{"customers": [{...}, ...], "orders": [{...}, ...]}``.
        """
        ...

    @abstractmethod
    def close(self) -> None:
        """Release any connections or resources held by this extractor."""
        ...
