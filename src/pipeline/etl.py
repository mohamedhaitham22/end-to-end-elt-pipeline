"""
ETL pipeline orchestrator.

``ETLPipeline`` coordinates extraction and loading while remaining completely
independent of Airflow or any other orchestration framework.  Orchestration
concerns (temp files, XCom, task retries) belong in the DAG layer.

Exposed public API:

- ``extract()``  — pull and validate data from the source.
- ``load(data)`` — push data into Snowflake.
- ``run()``      — convenience wrapper that calls ``extract()`` then ``load()``.
"""

from typing import Dict, List

from ..extract.base import BaseExtractor
from ..load.snowflake import SnowflakeLoader
from ..utils.logger import setup_logger
from ..utils.timer import Timer


logger = setup_logger(__name__)


class ETLPipeline:
    """
    Orchestrates the ELT pipeline steps: extract → load.

    Responsibilities:
    - Delegate extraction to the injected ``BaseExtractor``.
    - Delegate loading to the injected ``SnowflakeLoader``.
    - Log execution timing and row-count summaries.
    - Clean up resources on completion or failure.

    **Not** responsible for:
    - Airflow task definitions or XCom.
    - Temporary file management.
    - Business transformations (those belong in dbt).

    Args:
        extractor: A concrete ``BaseExtractor`` instance (e.g. ``PostgresExtractor``).
        loader:    A ``SnowflakeLoader`` instance (not yet connected at construction).

    Example — single-step run::

        pipeline = ETLPipeline(extractor, loader)
        row_counts = pipeline.run()

    Example — split steps (Airflow tasks)::

        data = pipeline.extract()
        # ... persist data to Parquet in the DAG layer ...
        row_counts = pipeline.load(data)
    """

    def __init__(self, extractor: BaseExtractor, loader: SnowflakeLoader) -> None:
        self._extractor = extractor
        self._loader = loader

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def extract(self) -> Dict[str, List[dict]]:
        """
        Extract validated data from the source system.

        Calls the injected extractor and closes its connection afterwards.

        Returns:
            Dict mapping table names to lists of validated row dicts.

        Raises:
            Exception: Re-raises any error from the extractor after logging.
        """
        logger.info("ETLPipeline.extract() — starting.")

        try:
            with Timer() as t:
                data = self._extractor.extract()
            logger.info("ETLPipeline.extract() — complete (%s).", t.elapsed_str)
            return data

        except Exception as exc:
            logger.error("ETLPipeline.extract() failed: %s", exc, exc_info=True)
            raise

        finally:
            self._extractor.close()

    def load(self, data: Dict[str, List[dict]]) -> Dict[str, int]:
        """
        Load extracted data into Snowflake.

        Opens the Snowflake connection, runs the full-refresh load for all
        tables, then closes the connection.

        Args:
            data: Dict mapping table names to lists of validated row dicts,
                  as returned by ``extract()``.

        Returns:
            Dict mapping table names to the number of rows loaded.

        Raises:
            Exception: Re-raises any error from the loader after logging.
        """
        logger.info("ETLPipeline.load() — starting.")

        try:
            with Timer() as t:
                self._loader.connect()
                results = self._loader.load(data)
            logger.info("ETLPipeline.load() — complete (%s).", t.elapsed_str)
            return results

        except Exception as exc:
            logger.error("ETLPipeline.load() failed: %s", exc, exc_info=True)
            raise

        finally:
            self._loader.close()

    def run(self) -> Dict[str, int]:
        """
        Run the full ELT pipeline: extract → load.

        Convenience method for single-process execution where both steps run
        in the same callable.  Resources are cleaned up in ``finally`` blocks
        regardless of success or failure.

        Returns:
            Dict mapping table names to rows loaded into Snowflake.

        Raises:
            Exception: Re-raises any unhandled error after logging.
        """
        logger.info("=" * 55)
        logger.info("ETLPipeline.run() — starting.")
        logger.info("=" * 55)

        try:
            with Timer() as total_timer:
                # Step 1 — Extract
                with Timer() as extract_timer:
                    data = self._extractor.extract()
                logger.info("Extract step complete (%s).", extract_timer.elapsed_str)

                # Step 2 — Load
                with Timer() as load_timer:
                    self._loader.connect()
                    results = self._loader.load(data)
                logger.info("Load step complete (%s).", load_timer.elapsed_str)

            logger.info("=" * 55)
            logger.info(
                "ETLPipeline.run() — finished successfully in %s.",
                total_timer.elapsed_str,
            )
            logger.info("=" * 55)
            return results

        except Exception as exc:
            logger.error("ETLPipeline.run() failed: %s", exc, exc_info=True)
            raise

        finally:
            self._loader.close()
            self._extractor.close()
