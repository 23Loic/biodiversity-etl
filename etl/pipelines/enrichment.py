"""
Pipeline Bronze - Étape 3: Enrichissement

Pour les espèces retenues:
1. Récupérer le HTML brut de Wikipedia
2. Récupérer les métadonnées (images, descriptions) depuis GBIF

Stockage: Parquet avec colonnes BLOB pour le contenu brut.
"""

import asyncio
import logging
import json
from pathlib import Path
from datetime import datetime

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from config import settings
from etl.core import (
    StateManager,
    TaskStatus,
    TaskType,
    Task,
    create_gbif_client,
    create_wikipedia_client,
    PermanentAPIError,
    write_parquet_atomic,
    ParquetBatchWriter
)

logger = logging.getLogger(__name__)


# =============================================================================
# SCHÉMAS PARQUET
# =============================================================================

WIKIPEDIA_SCHEMA = pa.schema([
    ("species_key", pa.int64()),
    ("scientific_name", pa.string()),
    ("wikipedia_page_id", pa.int64()),
    ("wikipedia_title", pa.string()),
    ("wikipedia_url", pa.string()),
    ("html_content", pa.large_binary()),  # HTML brut (peut être gros)
    ("extract_text", pa.string()),         # Extrait texte propre
    ("categories", pa.list_(pa.string())), # Catégories Wikipedia
    ("fetched_at", pa.timestamp("ms"))
])

GBIF_MEDIA_SCHEMA = pa.schema([
    ("species_key", pa.int64()),
    ("scientific_name", pa.string()),
    ("vernacular_names", pa.string()),      # JSON array
    ("descriptions", pa.string()),          # JSON array
    ("images", pa.string()),                # JSON array avec URLs
    ("distribution", pa.string()),          # JSON array
    ("fetched_at", pa.timestamp("ms"))
])


# =============================================================================
# ENRICHISSEMENT WIKIPEDIA
# =============================================================================

async def fetch_wikipedia_content(
    client,
    scientific_name: str,
    species_key: int
) -> dict | None:
    """
    Récupère le contenu complet d'une page Wikipedia.
    
    Utilise plusieurs appels API pour:
    1. Résolution du titre + extrait texte
    2. Contenu HTML complet
    3. Catégories
    """
    base_params = settings.wikipedia.default_params.copy()
    
    # 1. Query de base avec extrait
    params = {
        **base_params,
        "titles": scientific_name,
        "redirects": "1",
        "prop": "extracts|pageprops|info",
        "exintro": "1",           # Juste l'intro
        "explaintext": "1",       # Texte brut (pas HTML)
        "inprop": "url"
    }
    
    response = await client.safe_get_json(settings.wikipedia.api_base_url, params)
    
    if not response.success:
        return None
    
    pages = response.data.get("query", {}).get("pages", [])
    if not pages or pages[0].get("missing"):
        return None
    
    page = pages[0]
    page_id = page.get("pageid")
    title = page.get("title")
    
    if not page_id:
        return None
    
    # 2. Récupérer le HTML complet
    html_params = {
        **base_params,
        "pageids": page_id,
        "prop": "revisions",
        "rvprop": "content",
        "rvslots": "main"
    }
    
    html_response = await client.safe_get_json(settings.wikipedia.api_base_url, html_params)
    
    html_content = None
    if html_response.success:
        html_pages = html_response.data.get("query", {}).get("pages", [])
        if html_pages:
            revisions = html_pages[0].get("revisions", [])
            if revisions:
                slots = revisions[0].get("slots", {})
                html_content = slots.get("main", {}).get("content", "")
    
    # 3. Récupérer les catégories
    cat_params = {
        **base_params,
        "pageids": page_id,
        "prop": "categories",
        "cllimit": "50"
    }
    
    cat_response = await client.safe_get_json(settings.wikipedia.api_base_url, cat_params)
    
    categories = []
    if cat_response.success:
        cat_pages = cat_response.data.get("query", {}).get("pages", [])
        if cat_pages:
            cats = cat_pages[0].get("categories", [])
            categories = [c.get("title", "").replace("Category:", "") for c in cats]
    
    return {
        "species_key": species_key,
        "scientific_name": scientific_name,
        "wikipedia_page_id": page_id,
        "wikipedia_title": title,
        "wikipedia_url": page.get("fullurl", f"https://en.wikipedia.org/wiki/{title}"),
        "html_content": (html_content or "").encode("utf-8"),
        "extract_text": page.get("extract", ""),
        "categories": categories,
        "fetched_at": datetime.utcnow()
    }


async def enrich_with_wikipedia(
    state_manager: StateManager,
    filtered_parquets: list[Path],
    output_parquet: Path,
    batch_size: int = 10  # Très conservateur pour Wikipedia
) -> int:
    """
    Enrichit les espèces avec le contenu Wikipedia.
    
    Returns:
        Nombre d'espèces enrichies
    """
    logger.info("Enrichissement Wikipedia")
    
    # 1. Charger toutes les espèces à enrichir
    species_list = []
    con = duckdb.connect()
    
    for parquet_path in filtered_parquets:
        if parquet_path.exists():
            data = con.execute(f"""
                SELECT species_key, scientific_name, canonical_name
                FROM '{parquet_path}'
            """).fetchall()
            species_list.extend([(row[0], row[2] or row[1]) for row in data])
    
    con.close()
    
    logger.info(f"  {len(species_list):,} espèces à enrichir")
    
    # 2. Enregistrer les tâches
    state_manager.register_tasks(TaskType.WIKI_CONTENT, species_list)
    state_manager.reset_stale_in_progress()
    
    # 3. Préparer le writer
    enriched_records = []
    
    async with create_wikipedia_client() as client:
        pending_tasks = list(state_manager.get_pending_tasks(TaskType.WIKI_CONTENT))
        logger.info(f"  {len(pending_tasks)} tâches à traiter")
        
        for i in range(0, len(pending_tasks), batch_size):
            batch = pending_tasks[i:i + batch_size]
            
            for task in batch:
                state_manager.mark_in_progress(task.task_id)
            
            # Traitement du batch
            results = await asyncio.gather(*[
                fetch_wikipedia_content(client, task.scientific_name, task.species_key)
                for task in batch
            ], return_exceptions=True)
            
            for task, result in zip(batch, results):
                if isinstance(result, Exception):
                    state_manager.mark_failed(task.task_id, str(result))
                elif result is None:
                    state_manager.mark_failed(
                        task.task_id,
                        "Contenu Wikipedia non récupérable",
                        permanent=True
                    )
                else:
                    state_manager.mark_success(
                        task.task_id,
                        str(result.get("wikipedia_page_id", ""))
                    )
                    enriched_records.append(result)
            
            # Sauvegarde intermédiaire tous les 100 records
            if len(enriched_records) >= 100:
                _save_wikipedia_batch(enriched_records, output_parquet)
                enriched_records.clear()
            
            if (i + batch_size) % 100 == 0:
                logger.info(f"  Progression: {i + batch_size:,}/{len(pending_tasks):,}")
    
    # 4. Sauvegarde finale
    if enriched_records:
        _save_wikipedia_batch(enriched_records, output_parquet)
    
    # Compter le total
    if output_parquet.exists():
        count = pq.read_metadata(output_parquet).num_rows
        logger.info(f"  {count:,} espèces enrichies avec Wikipedia")
        return count
    
    return 0


def _save_wikipedia_batch(records: list[dict], output_path: Path):
    """Sauvegarde un batch de records Wikipedia en Parquet (append)"""
    table = pa.Table.from_pylist(records, schema=WIKIPEDIA_SCHEMA)
    
    if output_path.exists():
        existing = pq.read_table(output_path)
        table = pa.concat_tables([existing, table])
    
    write_parquet_atomic(table, output_path)


# =============================================================================
# ENRICHISSEMENT GBIF (Images, Descriptions)
# =============================================================================

async def fetch_gbif_metadata(
    client,
    species_key: int,
    scientific_name: str
) -> dict | None:
    """
    Récupère les métadonnées GBIF pour une espèce:
    - Noms vernaculaires
    - Descriptions
    - Médias/images
    - Distribution
    """
    base_url = settings.gbif.api_base_url
    
    result = {
        "species_key": species_key,
        "scientific_name": scientific_name,
        "vernacular_names": "[]",
        "descriptions": "[]",
        "images": "[]",
        "distribution": "[]",
        "fetched_at": datetime.utcnow()
    }
    
    # 1. Noms vernaculaires
    vn_response = await client.safe_get_json(
        f"{base_url}/species/{species_key}/vernacularNames",
        {"limit": 100}
    )
    if vn_response.success:
        names = vn_response.data.get("results", [])
        result["vernacular_names"] = json.dumps([
            {"name": n.get("vernacularName"), "language": n.get("language")}
            for n in names if n.get("vernacularName")
        ])
    
    # 2. Descriptions
    desc_response = await client.safe_get_json(
        f"{base_url}/species/{species_key}/descriptions",
        {"limit": 20}
    )
    if desc_response.success:
        descs = desc_response.data.get("results", [])
        result["descriptions"] = json.dumps([
            {"type": d.get("type"), "description": d.get("description", "")[:5000]}
            for d in descs if d.get("description")
        ])
    
    # 3. Médias
    media_response = await client.safe_get_json(
        f"{base_url}/species/{species_key}/media",
        {"limit": 20}
    )
    if media_response.success:
        media = media_response.data.get("results", [])
        result["images"] = json.dumps([
            {
                "identifier": m.get("identifier"),
                "type": m.get("type"),
                "format": m.get("format"),
                "license": m.get("license"),
                "creator": m.get("creator"),
                "source": m.get("source")
            }
            for m in media if m.get("identifier")
        ])
    
    # 4. Distribution
    dist_response = await client.safe_get_json(
        f"{base_url}/species/{species_key}/distributions",
        {"limit": 100}
    )
    if dist_response.success:
        dists = dist_response.data.get("results", [])
        result["distribution"] = json.dumps([
            {"locality": d.get("locality"), "country": d.get("country")}
            for d in dists if d.get("locality") or d.get("country")
        ])
    
    return result


async def enrich_with_gbif_media(
    state_manager: StateManager,
    filtered_parquets: list[Path],
    output_parquet: Path,
    batch_size: int = 50
) -> int:
    """
    Enrichit les espèces avec les métadonnées GBIF.
    """
    logger.info("Enrichissement GBIF (médias, descriptions)")
    
    # 1. Charger les espèces
    species_list = []
    con = duckdb.connect()
    
    for parquet_path in filtered_parquets:
        if parquet_path.exists():
            data = con.execute(f"""
                SELECT species_key, scientific_name
                FROM '{parquet_path}'
            """).fetchall()
            species_list.extend(data)
    
    con.close()
    
    logger.info(f"  {len(species_list):,} espèces à enrichir")
    
    # 2. Enregistrer les tâches
    state_manager.register_tasks(TaskType.GBIF_MEDIA, species_list)
    state_manager.reset_stale_in_progress()
    
    # 3. Traitement
    enriched_records = []
    
    async with create_gbif_client() as client:
        pending_tasks = list(state_manager.get_pending_tasks(TaskType.GBIF_MEDIA))
        logger.info(f"  {len(pending_tasks)} tâches à traiter")
        
        for i in range(0, len(pending_tasks), batch_size):
            batch = pending_tasks[i:i + batch_size]
            
            for task in batch:
                state_manager.mark_in_progress(task.task_id)
            
            results = await asyncio.gather(*[
                fetch_gbif_metadata(client, task.species_key, task.scientific_name)
                for task in batch
            ], return_exceptions=True)
            
            for task, result in zip(batch, results):
                if isinstance(result, Exception):
                    state_manager.mark_failed(task.task_id, str(result))
                elif result is None:
                    state_manager.mark_failed(task.task_id, "Aucune donnée GBIF", permanent=True)
                else:
                    state_manager.mark_success(task.task_id)
                    enriched_records.append(result)
            
            # Sauvegarde intermédiaire
            if len(enriched_records) >= 500:
                _save_gbif_batch(enriched_records, output_parquet)
                enriched_records.clear()
            
            if (i + batch_size) % 500 == 0:
                logger.info(f"  Progression: {i + batch_size:,}/{len(pending_tasks):,}")
    
    # 4. Sauvegarde finale
    if enriched_records:
        _save_gbif_batch(enriched_records, output_parquet)
    
    if output_parquet.exists():
        count = pq.read_metadata(output_parquet).num_rows
        logger.info(f"  {count:,} espèces enrichies avec GBIF")
        return count
    
    return 0


def _save_gbif_batch(records: list[dict], output_path: Path):
    """Sauvegarde un batch de records GBIF en Parquet"""
    table = pa.Table.from_pylist(records, schema=GBIF_MEDIA_SCHEMA)
    
    if output_path.exists():
        existing = pq.read_table(output_path)
        table = pa.concat_tables([existing, table])
    
    write_parquet_atomic(table, output_path)


# =============================================================================
# ORCHESTRATION
# =============================================================================

async def run_enrichment(
    state_manager: StateManager,
    filtered_paths: dict[str, Path]
) -> dict[str, Path]:
    """
    Exécute l'enrichissement complet.
    
    Returns:
        Dict des fichiers de sortie
    """
    logger.info("=" * 60)
    logger.info("ÉTAPE 3: Enrichissement")
    logger.info("=" * 60)
    
    parquet_files = [p for p in filtered_paths.values() if p.exists()]
    
    output_paths = {}
    
    # Enrichissement Wikipedia
    wiki_output = settings.paths.bronze_dir / "enriched_wikipedia.parquet"
    wiki_count = await enrich_with_wikipedia(
        state_manager,
        parquet_files,
        wiki_output
    )
    if wiki_count > 0:
        output_paths["wikipedia"] = wiki_output
    
    # Enrichissement GBIF
    gbif_output = settings.paths.bronze_dir / "enriched_gbif_media.parquet"
    gbif_count = await enrich_with_gbif_media(
        state_manager,
        parquet_files,
        gbif_output
    )
    if gbif_count > 0:
        output_paths["gbif_media"] = gbif_output
    
    logger.info("Enrichissement terminé")
    return output_paths


if __name__ == "__main__":
    import asyncio
    logging.basicConfig(level=logging.INFO)
    
    from config import ensure_directories
    ensure_directories()
    
    state_manager = StateManager(settings.paths.state_db_path)
    
    filtered_paths = {
        "Animalia": settings.paths.bronze_dir / "species_animalia_europe.parquet",
        "Plantae": settings.paths.bronze_dir / "species_plantae_notable.parquet"
    }
    
    asyncio.run(run_enrichment(state_manager, filtered_paths))
