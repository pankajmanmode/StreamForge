"""Data quality checks for processed StreamForge events."""

from typing import Any


class QualityCheckError(RuntimeError):
    """Raised when one or more data quality checks fail."""


REQUIRED_COLUMNS = {
    "event_id",
    "event_type",
    "event_timestamp",
    "schema_version",
    "customer_id",
    "email",
    "product_id",
    "order_id",
    "amount",
    "currency",
    "source_raw_event_id",
}


def run_quality_checks(connection: Any) -> dict[str, int]:
    """Run data quality checks against processed_events.

    Returns a dictionary containing the number of violations
    found by each check. A value of zero means the check passed.
    """
    cursor = connection.cursor()

    try:
        # Check 1: Verify that the expected database columns exist.
        cursor.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_name = %s
              AND table_schema = current_schema()
            """,
            ("processed_events",),
        )

        existing_columns = {row[0] for row in cursor.fetchall()}
        missing_columns = REQUIRED_COLUMNS - existing_columns

        if missing_columns:
            return {"missing_required_columns": len(missing_columns)}

        # Checks 2–6: Validate the processed records.
        cursor.execute(
            """
            SELECT
                COUNT(*) FILTER (
                    WHERE event_id IS NULL
                       OR event_type IS NULL
                       OR event_timestamp IS NULL
                       OR schema_version IS NULL
                       OR source_raw_event_id IS NULL
                ) AS null_required_fields,

                COUNT(*) FILTER (
                    WHERE
                        (event_type = 'customer_registered'
                         AND (
                             customer_id IS NULL OR customer_id = ''
                             OR email IS NULL OR email = ''
                         ))
                        OR
                        (event_type = 'product_viewed'
                         AND (
                             customer_id IS NULL OR customer_id = ''
                             OR product_id IS NULL OR product_id = ''
                         ))
                        OR
                        (event_type = 'order_created'
                         AND (
                             customer_id IS NULL OR customer_id = ''
                             OR order_id IS NULL OR order_id = ''
                             OR amount IS NULL
                             OR currency IS NULL
                         ))
                ) AS missing_event_fields,

                COUNT(*) FILTER (
                    WHERE event_type NOT IN (
                        'customer_registered',
                        'product_viewed',
                        'order_created'
                    )
                    OR schema_version <> '1.0'
                ) AS invalid_event_definitions,

                COUNT(*) FILTER (
                    WHERE event_type = 'order_created'
                      AND (
                          amount <= 0
                          OR currency !~ '^[A-Z]{3}$'
                      )
                ) AS invalid_order_values,

                (
                    SELECT COUNT(*)
                    FROM (
                        SELECT event_id
                        FROM processed_events
                        GROUP BY event_id
                        HAVING COUNT(*) > 1
                    ) AS duplicates
                ) AS duplicate_event_ids,

                (
                    SELECT COUNT(*)
                    FROM (
                        SELECT source_raw_event_id
                        FROM processed_events
                        GROUP BY source_raw_event_id
                        HAVING COUNT(*) > 1
                    ) AS duplicates
                ) AS duplicate_source_references

            FROM processed_events
            """
        )

        row = cursor.fetchone()

        return {
            "null_required_fields": row[0],
            "missing_event_fields": row[1],
            "invalid_event_definitions": row[2],
            "invalid_order_values": row[3],
            "duplicate_event_ids": row[4],
            "duplicate_source_references": row[5],
        }

    finally:
        cursor.close()


def assert_quality_passed(results: dict[str, int]) -> None:
    """Raise an error if any quality check reports violations."""
    failures = {check: count for check, count in results.items() if count > 0}

    if failures:
        details = ", ".join(f"{check}: {count}" for check, count in failures.items())
        raise QualityCheckError(f"Data quality checks failed: {details}")
