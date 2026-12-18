"""Shared pytest fixtures for PySpark and PBIP/TMDL tests."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

_JAVA_17_HOME = Path("/usr/lib/jvm/java-17-openjdk-amd64")
if _JAVA_17_HOME.is_dir():
    os.environ["JAVA_HOME"] = str(_JAVA_17_HOME)
    os.environ["PATH"] = f"{_JAVA_17_HOME / 'bin'}:{os.environ.get('PATH', '')}"

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Create a lightweight local SparkSession for unit tests."""
    session = (
        SparkSession.builder.master("local[2]")
        .appName("sales-records-fabric-analytics-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
