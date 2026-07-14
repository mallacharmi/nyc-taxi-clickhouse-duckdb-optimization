"""
scripts/ch_config.py

Single source of truth for how every script connects to ClickHouse.
Override with environment variables if your ports differ:

    set CLICKHOUSE_HTTP_PORT=8124      (Windows cmd)
    $env:CLICKHOUSE_HTTP_PORT=8124     (PowerShell)
    export CLICKHOUSE_HTTP_PORT=8124   (bash)
"""

import os

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_HTTP_PORT = int(os.environ.get("CLICKHOUSE_HTTP_PORT", 8124))
CLICKHOUSE_NATIVE_PORT = int(os.environ.get("CLICKHOUSE_NATIVE_PORT", 9002))
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "")
