"""
Pipeline Bronze - Étape 1: Ingestion du GBIF Backbone.

Ce module gère:
1. Téléchargement du fichier Taxon.tsv (compressé)
2. Filtrage taxonomique (Animalia/Plantae, rang SPECIES, statut ACCEPTED)
3. Stockage en Parquet partitionné par royaume
"""

import gzip
import logging
from pathlib import Path
import hashlib

import duckdb
import pyarrow as pa

from config import settings
from etl.core import write_parquet_atomic, atomic_write

logger = logging.getLogger(__name__)

# Colonnes du GBIF Backbone simple.txt qu'on veut garder
BACKBONE_COLUMNS = [
    "taxonID",
    "parentNameUsageID",
    "acceptedNameUsageID",
    "canonicalName",
    "scientificName",
    "genericName",
    "specificEpithet",
    "taxonRank",
    "taxonomicStatus",
    "kingdom",
    "phylum",
    "class",
    "order",
    "family",
    "genus",
]


def download_backbone(
    force: bool = False,
    chunk_size: int = 8 * 1024 * 1024  # 8MB
) -> Path:
    """
    Télécharge le GBIF Backbone si non présent.
    Note: Cette fonction est synchrone car c'est un téléchargement unique et massif.
    
    Returns:
        Path vers le fichier décompressé
    """
    import requests  # Import local car utilisé uniquement ici
    
    raw_dir = settings.paths.raw_dir
    raw_dir.mkdir(parents=True, exist_ok=True)
    
    compressed_path = raw_dir / "backbone_simple.txt.gz"
    decompressed_path = raw_dir / "backbone_simple.txt"
    
    # Vérifier si déjà téléchargé
    if decompressed_path.exists() and not force:
        logger.info(f"Backbone déjà présent: {decompressed_path}")
        return decompressed_path
    
    # Téléchargement avec progression
    logger.info(f"Téléchargement du GBIF Backbone depuis {settings.gbif.backbone_url}")
    
    response = requests.get(settings.gbif.backbone_url, stream=True)
    response.raise_for_status()
    
    total_size = int(response.headers.get("content-length", 0))
    downloaded = 0
    
    with atomic_write(compressed_path, mode="wb") as f:
        for chunk in response.iter_content(chunk_size=chunk_size):
            f.write(chunk)
            downloaded += len(chunk)
            if total_size:
                progress = downloaded / total_size * 100
                if downloaded % (50 * chunk_size) == 0:  # Log tous les ~400MB
                    logger.info(f"Téléchargement: {progress:.1f}%")
    
    logger.info(f"Téléchargement terminé: {compressed_path}")
    
    # Décompression avec encodage UTF-8 explicite
    logger.info("Décompression du fichier...")
    with gzip.open(compressed_path, "rt", encoding="utf-8") as gz_in:
        with open(decompressed_path, "w", encoding="utf-8", errors="replace") as out:
            for line in gz_in:
                out.write(line)
    
    logger.info(f"Décompression terminée: {decompressed_path}")
    
    # Optionnel: supprimer le .gz pour économiser de l'espace
    # compressed_path.unlink()
    
    return decompressed_path


def filter_backbone_with_duckdb(
    input_path: Path,
    output_dir: Path,
    sample_limit: int | None = None
) -> dict[str, Path]:
    """
    Filtre le backbone avec DuckDB (ultra-performant pour les gros fichiers).
    
    Filtres appliqués:
    - kingdom IN ('Animalia', 'Plantae')
    - taxonRank = 'SPECIES'
    - taxonomicStatus = 'ACCEPTED'
    
    Returns:
        Dict {kingdom: path_to_parquet}
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    
    logger.info(f"Filtrage du backbone avec DuckDB: {input_path}")
    
    # Connexion DuckDB (in-memory ou sur disque si trop gros)
    con = duckdb.connect()
    
    # Configuration pour gros fichiers
    con.execute("SET memory_limit='4GB'")
    con.execute("SET threads=4")
    
    # Charger avec lecture streaming du TSV
    kingdoms = settings.gbif.target_kingdoms
    kingdoms_str = ", ".join(f"'{k}'" for k in kingdoms)
    
    # Requête de filtrage
    limit_clause = f"LIMIT {sample_limit}" if sample_limit else ""
    
    query = f"""
        SELECT
            taxonID::BIGINT as species_key,
            canonicalName as canonical_name,
            scientificName as scientific_name,
            genericName as genus_name,
            specificEpithet as species_epithet,
            kingdom,
            phylum,
            class as class_name,
            "order" as order_name,
            family,
            genus
        FROM read_csv(
            '{input_path}',
            delim='\t',
            header=true,
            quote='',
            escape='',
            ignore_errors=true,
            columns={{
                'taxonID': 'VARCHAR',
                'parentNameUsageID': 'VARCHAR',
                'acceptedNameUsageID': 'VARCHAR',
                'canonicalName': 'VARCHAR',
                'scientificName': 'VARCHAR',
                'genericName': 'VARCHAR',
                'specificEpithet': 'VARCHAR',
                'taxonRank': 'VARCHAR',
                'taxonomicStatus': 'VARCHAR',
                'kingdom': 'VARCHAR',
                'phylum': 'VARCHAR',
                'class': 'VARCHAR',
                'order': 'VARCHAR',
                'family': 'VARCHAR',
                'genus': 'VARCHAR'
            }}
        )
        WHERE 
            kingdom IN ({kingdoms_str})
            AND taxonRank = '{settings.gbif.target_rank}'
            AND taxonomicStatus = '{settings.gbif.target_status}'
            AND taxonID IS NOT NULL
            AND canonicalName IS NOT NULL
        {limit_clause}
    """
    
    # Exécuter et obtenir les stats
    result = con.execute(query)
    
    # Compter par royaume
    count_query = f"""
        SELECT kingdom, COUNT(*) as count
        FROM ({query}) AS filtered
        GROUP BY kingdom
    """
    counts = con.execute(count_query).fetchall()
    logger.info(f"Espèces filtrées par royaume: {dict(counts)}")
    
    # Écrire un Parquet par royaume
    output_paths = {}
    
    for kingdom in kingdoms:
        kingdom_query = f"""
            SELECT * FROM ({query}) AS filtered
            WHERE kingdom = '{kingdom}'
        """
        
        output_path = output_dir / f"species_{kingdom.lower()}_raw.parquet"
        
        # Écriture atomique via DuckDB COPY
        temp_path = output_path.with_suffix(".tmp.parquet")
        
        try:
            con.execute(f"""
                COPY ({kingdom_query}) 
                TO '{temp_path}' 
                (FORMAT PARQUET, COMPRESSION ZSTD)
            """)
            
            # Rename atomique
            temp_path.rename(output_path)
            output_paths[kingdom] = output_path
            
            # Stats
            row_count = con.execute(
                f"SELECT COUNT(*) FROM '{output_path}'"
            ).fetchone()[0]
            logger.info(f"  {kingdom}: {row_count:,} espèces -> {output_path}")
            
        except Exception:
            if temp_path.exists():
                temp_path.unlink()
            raise
    
    con.close()
    return output_paths


def get_species_list(parquet_path: Path) -> list[tuple[int, str]]:
    """
    Charge la liste (species_key, scientific_name) depuis un Parquet.
    Utilisé pour enregistrer les tâches dans le StateManager.
    """
    con = duckdb.connect()
    result = con.execute(f"""
        SELECT species_key, scientific_name 
        FROM '{parquet_path}'
    """).fetchall()
    con.close()
    return result


def run_backbone_ingestion(
    force_download: bool = False,
    sample_limit: int | None = None
) -> dict[str, Path]:
    """
    Exécute l'ingestion complète du backbone.
    
    Returns:
        Dict {kingdom: parquet_path}
    """
    logger.info("=" * 60)
    logger.info("ÉTAPE 1: Ingestion GBIF Backbone")
    logger.info("=" * 60)
    
    # 1. Télécharger si nécessaire
    backbone_path = download_backbone(force=force_download)
    
    # 2. Filtrer et écrire en Parquet
    output_paths = filter_backbone_with_duckdb(
        input_path=backbone_path,
        output_dir=settings.paths.bronze_dir,
        sample_limit=sample_limit or settings.sample_size
    )
    
    logger.info("Ingestion backbone terminée")
    return output_paths


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    
    # Test avec échantillon limité
    paths = run_backbone_ingestion(sample_limit=10000)
    print(f"Fichiers créés: {paths}")
