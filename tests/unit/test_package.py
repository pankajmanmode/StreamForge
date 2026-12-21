"""Tests for the StreamForge package foundation."""

import streamforge


def test_package_exposes_version() -> None:
    assert streamforge.__version__ == "0.1.0"
