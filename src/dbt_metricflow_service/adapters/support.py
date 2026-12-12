from __future__ import annotations

import logging
from importlib.metadata import version

from dbt_metricflow_service import constants as strings

logger = logging.getLogger(__name__)
METRICFLOW_PACKAGE_VERSION = version("metricflow")
METRICFLOW_SUPPORTED_ADAPTERS = frozenset(
    {
        "athena",
        "bigquery",
        "databricks",
        strings.DUCKDB_ADAPTER,
        strings.POSTGRES_ADAPTER,
        "redshift",
        "snowflake",
        "trino",
        "vertica",
    }
)
