"""Composants core du pipeline ETL"""

from .state_manager import StateManager, TaskStatus, TaskType, Task
from .http_client import (
    RobustHTTPClient,
    APIResponse,
    APIError,
    PermanentAPIError,
    TransientAPIError,
    create_gbif_client,
    create_wikipedia_client
)
from .io_utils import (
    atomic_write,
    write_parquet_atomic,
    append_to_parquet,
    ParquetBatchWriter,
    validate_parquet
)

__all__ = [
    "StateManager",
    "TaskStatus",
    "TaskType",
    "Task",
    "RobustHTTPClient",
    "APIResponse",
    "APIError",
    "PermanentAPIError",
    "TransientAPIError",
    "create_gbif_client",
    "create_wikipedia_client",
    "atomic_write",
    "write_parquet_atomic",
    "append_to_parquet",
    "ParquetBatchWriter",
    "validate_parquet"
]
