"""
Configuration centralisée du pipeline ETL Biodiversité.
Utilise pydantic-settings pour la validation et le support .env
"""

from pydantic_settings import BaseSettings
from pydantic import Field
from pathlib import Path
from typing import Literal


class APIRateLimits(BaseSettings):
    """Paramètres de rate limiting par API"""
    
    # GBIF API - Relativement permissif
    gbif_requests_per_second: float = Field(default=10.0, description="Requêtes/sec GBIF")
    gbif_concurrent_requests: int = Field(default=20, description="Requêtes simultanées GBIF")
    gbif_timeout_seconds: int = Field(default=30, description="Timeout requête GBIF")
    
    # MediaWiki API - TRÈS restrictif (risque de ban)
    wiki_requests_per_second: float = Field(default=1.0, description="Requêtes/sec Wikipedia - CRITIQUE")
    wiki_concurrent_requests: int = Field(default=5, description="Requêtes simultanées Wikipedia")
    wiki_timeout_seconds: int = Field(default=45, description="Timeout requête Wikipedia")
    wiki_burst_allowance: int = Field(default=3, description="Burst autorisé avant throttle")


class RetryConfig(BaseSettings):
    """Configuration des retries avec backoff exponentiel"""
    
    max_retries: int = Field(default=5, description="Nombre max de tentatives")
    base_delay_seconds: float = Field(default=1.0, description="Délai initial")
    max_delay_seconds: float = Field(default=60.0, description="Délai max entre retries")
    exponential_base: float = Field(default=2.0, description="Base exponentielle")
    
    # Codes HTTP pour retry vs échec permanent
    retry_status_codes: tuple = (429, 500, 502, 503, 504)
    permanent_failure_codes: tuple = (400, 404, 410, 451)


class PathConfig(BaseSettings):
    """Chemins du projet"""
    
    # Par défaut: dossier du projet (détecté automatiquement)
    base_dir: Path = Field(default_factory=lambda: Path(__file__).parent.parent)
    
    @property
    def data_dir(self) -> Path:
        return self.base_dir / "data"
    
    @property
    def raw_dir(self) -> Path:
        """Données brutes téléchargées (Taxon.tsv)"""
        return self.data_dir / "raw"
    
    @property
    def bronze_dir(self) -> Path:
        """Sortie de la couche Bronze (Parquet)"""
        return self.data_dir / "bronze"
    
    @property
    def state_db_path(self) -> Path:
        """Base SQLite de tracking d'état"""
        return self.data_dir / "state" / "pipeline_state.db"
    
    @property
    def logs_dir(self) -> Path:
        return self.base_dir / "logs"


class GBIFConfig(BaseSettings):
    """Configuration spécifique GBIF"""
    
    backbone_url: str = "https://hosted-datasets.gbif.org/datasets/backbone/current/simple.txt.gz"
    api_base_url: str = "https://api.gbif.org/v1"
    
    # Filtres taxonomiques
    target_kingdoms: tuple = ("Animalia", "Plantae")
    target_rank: str = "SPECIES"
    target_status: str = "ACCEPTED"
    
    # Filtre géographique Europe (codes ISO GBIF)
    europe_gadm_ids: tuple = (
        "AUT", "BEL", "BGR", "HRV", "CYP", "CZE", "DNK", "EST", "FIN", "FRA",
        "DEU", "GRC", "HUN", "IRL", "ITA", "LVA", "LTU", "LUX", "MLT", "NLD",
        "POL", "PRT", "ROU", "SVK", "SVN", "ESP", "SWE", "GBR", "NOR", "CHE",
        "ISL", "LIE", "MNE", "MKD", "ALB", "SRB", "BIH", "UKR", "BLR", "MDA"
    )


class WikipediaConfig(BaseSettings):
    """Configuration API Wikipedia/MediaWiki"""
    
    api_base_url: str = "https://en.wikipedia.org/w/api.php"
    
    # User-Agent OBLIGATOIRE (politique MediaWiki)
    user_agent: str = Field(
        default="BiodiversityETL/1.0 (contact@example.com) Python/aiohttp",
        description="User-Agent requis par MediaWiki - PERSONNALISER avec email valide"
    )
    
    # Paramètres de requête
    default_params: dict = {
        "action": "query",
        "format": "json",
        "formatversion": "2"
    }


class PipelineConfig(BaseSettings):
    """Configuration globale du pipeline"""
    
    # Taille des batches pour le traitement
    batch_size: int = Field(default=1000, description="Espèces par batch")
    checkpoint_frequency: int = Field(default=100, description="Sauvegarde état toutes les N espèces")
    
    # Limites de mémoire
    max_species_in_memory: int = Field(default=50000, description="Limite espèces en RAM")
    
    # Mode debug
    debug_mode: bool = Field(default=False)
    sample_size: int | None = Field(default=None, description="Limite pour tests (None = tout)")
    
    # Composants de config
    paths: PathConfig = Field(default_factory=PathConfig)
    rate_limits: APIRateLimits = Field(default_factory=APIRateLimits)
    retry: RetryConfig = Field(default_factory=RetryConfig)
    gbif: GBIFConfig = Field(default_factory=GBIFConfig)
    wikipedia: WikipediaConfig = Field(default_factory=WikipediaConfig)
    
    class Config:
        env_prefix = "BIODIV_"
        env_nested_delimiter = "__"


# Instance globale (singleton)
settings = PipelineConfig()


def ensure_directories():
    """Crée l'arborescence de dossiers si nécessaire"""
    for path in [
        settings.paths.raw_dir,
        settings.paths.bronze_dir,
        settings.paths.state_db_path.parent,
        settings.paths.logs_dir,
    ]:
        path.mkdir(parents=True, exist_ok=True)
