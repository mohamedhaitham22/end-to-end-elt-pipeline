"""
Snowflake loader — bulk-loads validated records into the Snowflake RAW schema.

Uses a full-refresh strategy on every run:
1. ``TRUNCATE`` the target table.
2. Bulk-insert via ``write_pandas()`` (Parquet-backed staging under the hood).

Responsibilities are split across focused public methods so callers can compose
them independently when needed (e.g. truncate all tables first, then load in
parallel in the future).
"""

from typing import Dict, List, Optional

import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

from ..config import settings
from ..utils.dataframe import records_to_dataframe
from ..utils.logger import setup_logger
from ..utils.timer import Timer


logger = setup_logger(__name__)


class SnowflakeLoader:
    """
    Loads validated pipeline records into Snowflake using a full-refresh strategy.

    Each ``load()`` call truncates the destination table then bulk-inserts the
    new data via ``write_pandas()``.  All operations target the schema defined
    in ``settings.SNOWFLAKE_SCHEMA`` (expected to be ``RAW``).

    Lifecycle::

        loader = SnowflakeLoader()
        loader.connect()
        try:
            results = loader.load(data)
        finally:
            loader.close()
    """

    def __init__(self) -> None:
        self._conn: Optional[snowflake.connector.SnowflakeConnection] = None

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def connect(self) -> None:
        """
        Open a Snowflake connection using credentials from ``settings``.

        Raises:
            snowflake.connector.errors.DatabaseError: On authentication or
                network failure.
        """
        logger.info(
            "Connecting to Snowflake — account=%s | database=%s | schema=%s",
            settings.SNOWFLAKE_ACCOUNT,
            settings.SNOWFLAKE_DATABASE,
            settings.SNOWFLAKE_SCHEMA,
        )
        self._conn = snowflake.connector.connect(
            account=settings.SNOWFLAKE_ACCOUNT,
            user=settings.SNOWFLAKE_USER,
            password=settings.SNOWFLAKE_PASSWORD,
            warehouse=settings.SNOWFLAKE_WAREHOUSE,
            database=settings.SNOWFLAKE_DATABASE,
            schema=settings.SNOWFLAKE_SCHEMA,
            role=settings.SNOWFLAKE_ROLE,
        )
        logger.info("Snowflake connection established.")

    def close(self) -> None:
        """
        Close the active Snowflake connection.

        Safe to call when no connection is open.
        """
        if self._conn is not None:
            logger.debug("Closing Snowflake connection.")
            self._conn.close()
            self._conn = None

    # ------------------------------------------------------------------
    # Public loading API
    # ------------------------------------------------------------------

    def load(self, data: Dict[str, List[dict]]) -> Dict[str, int]:
        """
        Truncate and reload all tables in ``data`` into Snowflake.

        For each table, calls ``truncate_table()`` then ``load_table()``
        in sequence. Tables with zero records are skipped with a warning.

        Args:
            data: Dict mapping table names to lists of validated row dicts.

        Returns:
            Dict mapping table names to the number of rows loaded.

        Raises:
            RuntimeError: If ``connect()`` has not been called.
        """
        self._require_connection()

        results: Dict[str, int] = {}

        with Timer() as total_timer:
            for table_name, records in data.items():
                if not records:
                    logger.warning("[%s] No records to load — skipping.", table_name)
                    results[table_name] = 0
                    continue

                with Timer() as t:
                    df = records_to_dataframe(records)
                    self.truncate_table(table_name)
                    rows_loaded = self.load_table(table_name, df)

                results[table_name] = rows_loaded
                logger.info(
                    "[%s] %d rows loaded (%s).", table_name, rows_loaded, t.elapsed_str
                )

        logger.info(
            "Load complete: %d tables | %d total rows | %s",
            len(results),
            sum(results.values()),
            total_timer.elapsed_str,
        )
        self._log_summary(results)
        return results

    def truncate_table(self, table_name: str) -> None:
        """
        Truncate a Snowflake table in the configured RAW schema.

        Uses ``TRUNCATE TABLE IF EXISTS`` so the call is idempotent even if
        the table does not yet exist (e.g. first-run setup).

        Args:
            table_name: Python-side table name (case-insensitive, will be
                        uppercased to match Snowflake convention).

        Raises:
            RuntimeError: If no connection is open.
        """
        self._require_connection()

        sf_table = table_name.upper()
        sf_schema = settings.SNOWFLAKE_SCHEMA.upper()
        sf_database = settings.SNOWFLAKE_DATABASE.upper()

        logger.debug(
            "Truncating %s.%s.%s...", sf_database, sf_schema, sf_table
        )
        cursor = self._conn.cursor()
        cursor.execute(
            f'TRUNCATE TABLE IF EXISTS "{sf_database}"."{sf_schema}"."{sf_table}"'
        )
        logger.debug("[%s] Truncated.", table_name)

    def load_table(self, table_name: str, df: pd.DataFrame) -> int:
        """
        Bulk-load a DataFrame into a Snowflake table using ``write_pandas()``.

        The DataFrame is expected to already have uppercased column names
        (as produced by ``records_to_dataframe()``).  The table must exist
        in Snowflake; use ``auto_create_table=False`` to enforce this contract.

        Args:
            table_name: Python-side table name (will be uppercased).
            df:         Prepared ``pd.DataFrame`` ready for Snowflake ingestion.

        Returns:
            Number of rows successfully loaded.

        Raises:
            RuntimeError: If the connection is not open, or if ``write_pandas``
                reports a failure.
        """
        self._require_connection()

        sf_table = table_name.upper()
        sf_schema = settings.SNOWFLAKE_SCHEMA.upper()
        sf_database = settings.SNOWFLAKE_DATABASE.upper()

        logger.debug(
            "[%s] Bulk-loading %d rows into %s.%s.%s via write_pandas...",
            table_name, len(df), sf_database, sf_schema, sf_table,
        )

        success, _num_chunks, num_rows, output = write_pandas(
            conn=self._conn,
            df=df,
            table_name=sf_table,
            schema=sf_schema,
            database=sf_database,
            quote_identifiers=False,
            auto_create_table=False,
        )

        if not success:
            raise RuntimeError(
                f"write_pandas failed for table '{sf_table}'. Details: {output}"
            )

        return num_rows

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _require_connection(self) -> None:
        """Raise ``RuntimeError`` if no Snowflake connection is open."""
        if self._conn is None:
            raise RuntimeError(
                "SnowflakeLoader is not connected. Call connect() first."
            )

    def _log_summary(self, results: Dict[str, int]) -> None:
        """Log a formatted load summary table."""
        logger.info("  %-20s  %s", "Table", "Rows Loaded")
        logger.info("  %s", "-" * 36)
        for table, count in results.items():
            logger.info("  %-20s  %d", table, count)
