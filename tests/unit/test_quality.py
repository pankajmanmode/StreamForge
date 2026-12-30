"""Unit tests for StreamForge data quality checks."""

from unittest.mock import MagicMock

import pytest

from streamforge.quality.checks import (
    REQUIRED_COLUMNS,
    QualityCheckError,
    assert_quality_passed,
    run_quality_checks,
)


def test_quality_checks_pass():
    """All quality checks should pass when there are no violations."""
    connection = MagicMock()
    cursor = connection.cursor.return_value

    cursor.fetchall.return_value = [(column,) for column in REQUIRED_COLUMNS]
    cursor.fetchone.return_value = (0, 0, 0, 0, 0, 0)

    results = run_quality_checks(connection)

    assert all(count == 0 for count in results.values())
    cursor.close.assert_called_once()


def test_quality_checks_detect_missing_columns():
    """Missing database columns should be reported."""
    connection = MagicMock()
    cursor = connection.cursor.return_value

    cursor.fetchall.return_value = [
        (column,) for column in REQUIRED_COLUMNS if column != "customer_id"
    ]

    results = run_quality_checks(connection)

    assert results == {"missing_required_columns": 1}
    cursor.close.assert_called_once()


def test_quality_checks_detect_violations():
    """Non-zero violation counts should be returned."""
    connection = MagicMock()
    cursor = connection.cursor.return_value

    cursor.fetchall.return_value = [(column,) for column in REQUIRED_COLUMNS]
    cursor.fetchone.return_value = (1, 2, 0, 1, 0, 0)

    results = run_quality_checks(connection)

    assert results["null_required_fields"] == 1
    assert results["missing_event_fields"] == 2
    assert results["invalid_order_values"] == 1


def test_assert_quality_passed():
    """No exception should be raised when all checks pass."""
    results = {
        "null_required_fields": 0,
        "missing_event_fields": 0,
        "invalid_event_definitions": 0,
    }

    assert_quality_passed(results)


def test_assert_quality_failed():
    """A clear exception should be raised when checks fail."""
    results = {
        "null_required_fields": 0,
        "missing_event_fields": 2,
        "invalid_order_values": 1,
    }

    with pytest.raises(QualityCheckError, match="Data quality checks failed"):
        assert_quality_passed(results)
