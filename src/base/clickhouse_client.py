import os

from src.base.utils import setup_config
from clickhouse_connect import get_client

_CONFIG = setup_config()
_ENDPOINT = _CONFIG["environment"]["monitoring"]["clickhouse_server"]
_CONNECTOR = _CONFIG["pipeline"]["monitoring"]["clickhouse_connector"]
CLICKHOUSE_HOSTNAME = _ENDPOINT["hostname"]
CLICKHOUSE_HTTP_PORT = int(_ENDPOINT.get("http_port", 8123))
CLICKHOUSE_CONNECT_TIMEOUT_SECONDS = float(
    _CONNECTOR.get("connect_timeout_seconds", 10)
)
CLICKHOUSE_OPERATION_TIMEOUT_SECONDS = float(
    _CONNECTOR.get("operation_timeout_seconds", 30)
)


def create_clickhouse_client(*, query_retries: int | None = None):
    """Connect to HAMSTRING's configured ClickHouse service."""

    options = {} if query_retries is None else {"query_retries": query_retries}
    return get_client(
        host=CLICKHOUSE_HOSTNAME,
        port=CLICKHOUSE_HTTP_PORT,
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "hamstring"),
        connect_timeout=CLICKHOUSE_CONNECT_TIMEOUT_SECONDS,
        send_receive_timeout=CLICKHOUSE_OPERATION_TIMEOUT_SECONDS,
        **options,
    )
