"""DataFrame utilities for safe conversion of pipeline records into pandas DataFrames."""

from decimal import Decimal
from typing import List

import pandas as pd


def records_to_dataframe(records: List[dict]) -> pd.DataFrame:
    """
    Convert a list of validated row dicts into a pandas ``DataFrame``
    that is safe for Snowflake ingestion via ``write_pandas``.

    Transformations applied:

    - **Column names** are uppercased to match Snowflake's default identifier
      casing (e.g. ``customer_id`` → ``CUSTOMER_ID``).
    - **Decimal values** are cast to ``float`` to avoid type errors in the
      Snowflake connector.
    - **None / NaT** values are preserved as pandas ``None``, which
      ``write_pandas`` translates to SQL ``NULL``.

    Args:
        records: List of row dicts, typically produced by ``model.model_dump()``.

    Returns:
        A cleaned, Snowflake-ready ``pd.DataFrame``.
        Returns an empty ``DataFrame`` if ``records`` is empty.

    Example::

        from src.utils.dataframe import records_to_dataframe

        df = records_to_dataframe(validated_rows)
        write_pandas(conn, df, table_name="CUSTOMERS", ...)
    """
    if not records:
        return pd.DataFrame()

    # Cast Decimal → float (Snowflake connector does not handle Decimal natively)
    normalized: List[dict] = [
        {
            key: float(value) if isinstance(value, Decimal) else value
            for key, value in row.items()
        }
        for row in records
    ]

    df = pd.DataFrame(normalized)

    # Uppercase column names to match Snowflake convention
    df.columns = [col.upper() for col in df.columns]

    # Replace pandas NaN with None → SQL NULL in Snowflake
    df = df.where(pd.notna(df), other=None)

    return df
