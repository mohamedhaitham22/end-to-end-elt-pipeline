"""
PostgreSQL extractor — reads from the ``raw`` schema and validates every row.

Validation errors are collected into a ``ValidationReport`` rather than just
logged line-by-line, so callers have structured access to data quality results.
"""

from pathlib import Path
from typing import Dict, List, Optional, Tuple, Type

from pydantic import BaseModel, ValidationError
from sqlalchemy import text
from sqlalchemy.engine import Engine

from .base import BaseExtractor
from .report import InvalidRowRecord, TableValidationResult, ValidationReport
from ..config.database import engine as default_engine
from ..schema import (
    CustomerSchema,
    OrderItemSchema,
    OrderSchema,
    PaymentSchema,
    ProductSchema,
)
from ..utils.logger import setup_logger
from ..utils.timer import Timer


logger = setup_logger(__name__)


# Ordered to respect FK dependencies (parents before children)
TABLE_SCHEMA_MAP: Dict[str, Type[BaseModel]] = {
    "customers": CustomerSchema,
    "products": ProductSchema,
    "orders": OrderSchema,
    "order_items": OrderItemSchema,
    "payments": PaymentSchema,
}


class PostgresExtractor(BaseExtractor):
    """
    Extracts data from the PostgreSQL ``raw`` schema, validates every row
    using the matching Pydantic v2 schema, and produces a structured
    ``ValidationReport`` capturing all quality issues.

    Invalid rows are **skipped** and **recorded** in the report — they never
    reach the loader. The pipeline always continues even when invalid rows exist.

    After a successful call to ``extract()``, the report is available on
    ``self.report`` and optionally saved to disk if ``report_path`` was provided.

    Args:
        engine:      Optional SQLAlchemy ``Engine`` connected to the PostgreSQL source.
                     If ``None``, defaults to the shared singleton engine from ``database.py``.
        report_path: Optional path where the JSON validation report will be
                     written after extraction (e.g. ``Path("logs/validation_report.json")``).
                     If ``None``, the report is generated in memory only.
    """

    def __init__(
        self,
        engine: Optional[Engine] = None,
        report_path: Optional[Path] = None,
    ) -> None:
        self._engine = engine if engine is not None else default_engine
        self._report_path = report_path
        self.report: Optional[ValidationReport] = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def extract(self) -> Dict[str, List[dict]]:
        """
        Extract and validate all tables from the PostgreSQL ``raw`` schema.

        Iterates through ``TABLE_SCHEMA_MAP`` in FK dependency order, queries
        each table, and validates every row against its Pydantic schema.

        Side effects:
            - Sets ``self.report`` with the completed ``ValidationReport``.
            - Writes the report to ``self._report_path`` (if configured).

        Returns:
            Dict mapping table names to lists of validated row dicts.
        """
        logger.info("=" * 55)
        logger.info("PostgresExtractor: starting extraction (schema=raw).")
        logger.info("=" * 55)

        report = ValidationReport()
        results: Dict[str, List[dict]] = {}

        with Timer() as total_timer:
            for table_name, schema_cls in TABLE_SCHEMA_MAP.items():
                with Timer() as t:
                    valid_rows, table_result = self._extract_table(
                        table_name, schema_cls
                    )

                results[table_name] = valid_rows
                report.add_result(table_result)

                logger.info(
                    "[%s] total=%d  valid=%d  invalid=%d  (%s)",
                    table_name,
                    table_result.total_rows,
                    table_result.valid_rows,
                    table_result.invalid_rows,
                    t.elapsed_str,
                )

        logger.info(
            "Extraction complete: %d tables | %d valid rows | %d invalid rows | %s",
            len(results),
            report.total_valid,
            report.total_invalid,
            total_timer.elapsed_str,
        )

        if not report.is_clean:
            logger.warning(
                "Validation issues detected — %d invalid rows skipped across all tables.",
                report.total_invalid,
            )

        # Persist report
        self.report = report
        if self._report_path is not None:
            report.save_json(self._report_path)
            logger.info("Validation report saved to: %s", self._report_path)

        return results

    def close(self) -> None:
        """
        Dispose the custom engine connection pool if one was provided.

        Safe to call multiple times. Does not dispose the shared singleton engine.
        """
        if self._engine is not default_engine:
            logger.debug("PostgresExtractor: disposing custom engine connection pool.")
            self._engine.dispose()
        else:
            logger.debug("PostgresExtractor: finished using shared singleton engine.")

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _extract_table(
        self,
        table_name: str,
        schema_cls: Type[BaseModel],
    ) -> Tuple[List[dict], TableValidationResult]:
        """
        Query a single table, validate each row, and return valid records
        alongside the table's ``TableValidationResult``.

        Args:
            table_name: Name of the table inside the ``raw`` schema.
            schema_cls: Pydantic model class to validate each row against.

        Returns:
            Tuple of (valid_records, TableValidationResult).
        """
        validated: List[dict] = []
        invalid_records: List[InvalidRowRecord] = []

        logger.debug("Querying raw.%s...", table_name)

        with self._engine.connect() as conn:
            result = conn.execute(text(f"SELECT * FROM raw.{table_name}"))
            rows = result.mappings().all()

        total = len(rows)

        for idx, row in enumerate(rows):
            try:
                record = schema_cls.model_validate(dict(row))
                validated.append(record.model_dump())
            except ValidationError as exc:
                errors = exc.errors(include_url=False)
                invalid_records.append(InvalidRowRecord(row_index=idx, errors=errors))
                logger.warning(
                    "[%s] Row %d failed validation (skipped): %s",
                    table_name,
                    idx,
                    errors,
                )

        table_result = TableValidationResult(
            table_name=table_name,
            total_rows=total,
            valid_rows=len(validated),
            invalid_rows=len(invalid_records),
            invalid_records=invalid_records,
        )

        return validated, table_result
