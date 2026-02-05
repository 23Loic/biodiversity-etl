"""
ETL Biodiversité - Couche Bronze (Ingestion)

Architecture:
- core/: Composants réutilisables (state, http, io)
- pipelines/: Logique métier (backbone, filtering, enrichment)
"""

from .core import (
    StateManager,
    TaskStatus,
    TaskType,
    RobustHTTPClient,
    create_gbif_client,
    create_wikipedia_client
)

from .pipelines import (
    run_backbone_ingestion,
    run_filtering,
    run_enrichment
)

__all__ = [
    "StateManager",
    "TaskStatus",
    "TaskType",
    "RobustHTTPClient",
    "create_gbif_client",
    "create_wikipedia_client",
    "run_backbone_ingestion",
    "run_filtering",
    "run_enrichment"
]
