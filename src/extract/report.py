"""
Validation reporting for the extraction phase.

After each extraction run, a ``ValidationReport`` is produced that captures
row-level detail for every table: how many rows were read, how many passed
validation, how many failed, and the exact Pydantic errors for each invalid row.

The report is serialised to JSON and saved to the ``logs/`` directory so that
data quality issues can be investigated without re-running the pipeline.
"""

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List


@dataclass
class InvalidRowRecord:
    """
    Detail record for a single row that failed Pydantic validation.

    Attributes:
        row_index: Zero-based index of the row within the queried result set.
        errors:    List of Pydantic error dicts (from ``ValidationError.errors()``).
    """

    row_index: int
    errors: List[Dict[str, Any]]


@dataclass
class TableValidationResult:
    """
    Validation summary for a single extracted table.

    Attributes:
        table_name:      Name of the PostgreSQL source table.
        total_rows:      Total number of rows read from the database.
        valid_rows:      Number of rows that passed Pydantic validation.
        invalid_rows:    Number of rows that failed validation and were skipped.
        invalid_records: Detailed records for each invalid row.
    """

    table_name: str
    total_rows: int
    valid_rows: int
    invalid_rows: int
    invalid_records: List[InvalidRowRecord] = field(default_factory=list)

    @property
    def is_clean(self) -> bool:
        """``True`` if no rows failed validation for this table."""
        return self.invalid_rows == 0


@dataclass
class ValidationReport:
    """
    Aggregated validation report covering all extracted tables in a single run.

    Created by ``PostgresExtractor.extract()`` and optionally persisted to disk
    via ``save_json()``.

    Attributes:
        generated_at: ISO-8601 UTC timestamp when the report was created.
        tables:       Dict mapping table names to their ``TableValidationResult``.
    """

    generated_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    tables: Dict[str, TableValidationResult] = field(default_factory=dict)

    # ------------------------------------------------------------------
    # Mutation
    # ------------------------------------------------------------------

    def add_result(self, result: TableValidationResult) -> None:
        """
        Register a table's validation result in the report.

        Args:
            result: ``TableValidationResult`` for the table.
        """
        self.tables[result.table_name] = result

    # ------------------------------------------------------------------
    # Aggregates
    # ------------------------------------------------------------------

    @property
    def total_rows(self) -> int:
        """Grand total of rows read across all tables."""
        return sum(r.total_rows for r in self.tables.values())

    @property
    def total_valid(self) -> int:
        """Grand total of valid rows across all tables."""
        return sum(r.valid_rows for r in self.tables.values())

    @property
    def total_invalid(self) -> int:
        """Grand total of invalid rows across all tables."""
        return sum(r.invalid_rows for r in self.tables.values())

    @property
    def is_clean(self) -> bool:
        """``True`` if every table had zero invalid rows."""
        return self.total_invalid == 0

    # ------------------------------------------------------------------
    # Serialisation
    # ------------------------------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        """
        Serialise the report to a plain ``dict`` suitable for JSON export.

        Returns:
            A nested dict with a top-level summary and per-table detail sections.
        """
        return {
            "generated_at": self.generated_at,
            "summary": {
                "total_rows": self.total_rows,
                "total_valid": self.total_valid,
                "total_invalid": self.total_invalid,
                "is_clean": self.is_clean,
            },
            "tables": {
                name: {
                    "total_rows": result.total_rows,
                    "valid_rows": result.valid_rows,
                    "invalid_rows": result.invalid_rows,
                    "is_clean": result.is_clean,
                    "invalid_records": [
                        {
                            "row_index": rec.row_index,
                            "errors": rec.errors,
                        }
                        for rec in result.invalid_records
                    ],
                }
                for name, result in self.tables.items()
            },
        }

    def save_json(self, path: Path) -> None:
        """
        Persist the report as a formatted JSON file.

        Parent directories are created automatically if they do not exist.
        An existing file at ``path`` will be overwritten.

        Args:
            path: Destination file path (e.g. ``Path("logs/validation_report.json")``).
        """
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)

        with path.open("w", encoding="utf-8") as fh:
            json.dump(self.to_dict(), fh, indent=2, default=str)
