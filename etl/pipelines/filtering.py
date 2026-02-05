"""
Pipeline Bronze - Étape 2: Filtrage "Smart"

Animalia: Vérifier présence en Europe via API GBIF occurrences
Plantae: Vérifier existence d'une page Wikipedia (notoriété)

Ce module implémente le pattern "fan-out/fan-in" async avec tracking d'état.
"""

import asyncio
import logging
from pathlib import Path
from typing import AsyncIterator
from dataclasses import dataclass

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from config import settings
from etl.core import (
    StateManager,
    TaskStatus,
    TaskType,
    Task,
    RobustHTTPClient,
    create_gbif_client,
    create_wikipedia_client,
    PermanentAPIError,
    TransientAPIError,
    write_parquet_atomic
)

logger = logging.getLogger(__name__)


@dataclass
class FilterResult:
    """Résultat d'un check de filtrage"""
    species_key: int
    passed: bool
    reason: str | None = None


# =============================================================================
# VÉRIFICATION PRÉSENCE EN EUROPE (utilisé par filter_by_europe_presence)
# =============================================================================

async def check_europe_presence(
    client: RobustHTTPClient,
    species_key: int,
    europe_countries: tuple[str, ...]
) -> FilterResult:
    """
    Vérifie si une espèce a des occurrences en Europe via GBIF API.
    
    Stratégie: Une seule requête avec filtre géographique.
    Si count > 0, l'espèce est présente en Europe.
    """
    # Construire le filtre par pays
    country_filter = ",".join(europe_countries)
    
    url = f"{settings.gbif.api_base_url}/occurrence/search"
    params = {
        "taxonKey": species_key,
        "country": country_filter,
        "limit": 0,  # On veut juste le count
        "hasCoordinate": "true"
    }
    
    response = await client.safe_get_json(url, params)
    
    if response.success:
        count = response.data.get("count", 0)
        passed = count > 0
        reason = f"{count} occurrences en Europe" if passed else "Aucune occurrence en Europe"
        return FilterResult(species_key=species_key, passed=passed, reason=reason)
    else:
        # En cas d'erreur API, on ne peut pas conclure
        return FilterResult(
            species_key=species_key,
            passed=False,
            reason=f"Erreur API: {response.error}"
        )


# =============================================================================
# FILTRAGE PLANTAE - Existence page Wikipedia
# =============================================================================

async def check_wikipedia_exists(
    client: RobustHTTPClient,
    scientific_name: str
) -> tuple[bool, str | None]:
    """
    Vérifie si une page Wikipedia existe pour ce nom scientifique.
    
    Stratégie: Utiliser l'API query avec titles.
    Si la page existe, on récupère son page_id.
    """
    params = {
        **settings.wikipedia.default_params,
        "titles": scientific_name,
        "redirects": "1"  # Suivre les redirections
    }
    
    response = await client.safe_get_json(
        settings.wikipedia.api_base_url,
        params
    )
    
    if not response.success:
        return False, f"Erreur API: {response.error}"
    
    pages = response.data.get("query", {}).get("pages", [])
    
    if not pages:
        return False, "Aucune page trouvée"
    
    page = pages[0]
    
    # Page manquante = "missing" dans la réponse
    if page.get("missing"):
        return False, "Page inexistante"
    
    page_id = page.get("pageid")
    if page_id:
        return True, str(page_id)
    
    return False, "Page sans ID"


async def filter_plantae_wikipedia(
    state_manager: StateManager,
    input_parquet: Path,
    output_parquet: Path,
    batch_size: int = 20  # Plus petit car Wikipedia est restrictif
) -> int:
    """
    Filtre les espèces Plantae par existence d'une page Wikipedia.
    
    Returns:
        Nombre d'espèces retenues
    """
    logger.info("Filtrage Plantae - Existence Wikipedia")
    
    # 1. Charger la liste des espèces
    con = duckdb.connect()
    species_data = con.execute(f"""
        SELECT species_key, scientific_name, canonical_name 
        FROM '{input_parquet}'
    """).fetchall()
    con.close()
    
    # Utiliser canonical_name pour la recherche Wikipedia (plus propre)
    species_list = [(row[0], row[2] or row[1]) for row in species_data]
    
    logger.info(f"  {len(species_list):,} espèces Plantae à vérifier")
    
    # 2. Enregistrer les tâches
    state_manager.register_tasks(TaskType.WIKI_CHECK, species_list)
    
    # 3. Reset des tâches bloquées
    state_manager.reset_stale_in_progress(older_than_minutes=30)
    
    # 4. Traitement async
    passed_species = []
    
    async with create_wikipedia_client() as client:
        pending_tasks = list(state_manager.get_pending_tasks(TaskType.WIKI_CHECK))
        logger.info(f"  {len(pending_tasks)} tâches à traiter")
        
        # Traitement par batch (plus petit pour Wikipedia)
        for i in range(0, len(pending_tasks), batch_size):
            batch = pending_tasks[i:i + batch_size]
            
            for task in batch:
                state_manager.mark_in_progress(task.task_id)
            
            # Exécution SÉQUENTIELLE pour Wikipedia (rate limit strict)
            # Ou parallèle très limité via le sémaphore du client
            results = await asyncio.gather(*[
                check_wikipedia_exists(client, task.scientific_name)
                for task in batch
            ], return_exceptions=True)
            
            for task, result in zip(batch, results):
                if isinstance(result, Exception):
                    state_manager.mark_failed(
                        task.task_id,
                        str(result),
                        permanent=isinstance(result, PermanentAPIError)
                    )
                else:
                    exists, info = result
                    if exists:
                        state_manager.mark_success(task.task_id, info)
                        passed_species.append(task.species_key)
                    else:
                        state_manager.mark_failed(task.task_id, info, permanent=True)
            
            if (i + batch_size) % 500 == 0:
                logger.info(f"  Progression: {i + batch_size:,}/{len(pending_tasks):,}")
    
    # 5. Fusionner avec les déjà validées
    already_passed = state_manager.get_successful_species(TaskType.WIKI_CHECK)
    all_passed = set(passed_species) | already_passed
    
    logger.info(f"  {len(all_passed):,} espèces avec page Wikipedia")
    
    # 6. Créer le Parquet filtré
    if all_passed:
        con = duckdb.connect()
        species_keys_str = ",".join(str(k) for k in all_passed)
        
        con.execute(f"""
            COPY (
                SELECT * FROM '{input_parquet}'
                WHERE species_key IN ({species_keys_str})
            ) TO '{output_parquet}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        con.close()
    
    return len(all_passed)


# =============================================================================
# FILTRAGE GÉNÉRIQUE PAR PRÉSENCE EN EUROPE
# =============================================================================

async def filter_by_europe_presence(
    state_manager: StateManager,
    input_parquet: Path,
    output_parquet: Path,
    kingdom: str,
    batch_size: int = 100
) -> int:
    """
    Filtre les espèces par présence en Europe (générique pour tout royaume).
    
    Returns:
        Nombre d'espèces retenues
    """
    logger.info(f"Filtrage {kingdom} - Présence Europe")
    
    # Déterminer le type de tâche selon le royaume
    if kingdom == "Animalia":
        task_type = TaskType.EUROPE_CHECK
    elif kingdom == "Plantae":
        task_type = TaskType.EUROPE_CHECK_PLANTAE
    else:
        raise ValueError(f"Kingdom non supporté: {kingdom}")
    
    # 1. Charger la liste des espèces
    con = duckdb.connect()
    species_list = con.execute(f"""
        SELECT species_key, scientific_name FROM '{input_parquet}'
    """).fetchall()
    con.close()
    
    logger.info(f"  {len(species_list):,} espèces {kingdom} à vérifier")
    
    # 2. Enregistrer les tâches
    state_manager.register_tasks(task_type, species_list)
    
    # 3. Reset des tâches bloquées (si reprise après crash)
    state_manager.reset_stale_in_progress(older_than_minutes=30)
    
    # 4. Traitement async
    passed_species = []
    
    async with create_gbif_client() as client:
        pending_tasks = list(state_manager.get_pending_tasks(task_type))
        logger.info(f"  {len(pending_tasks)} tâches à traiter")
        
        for i in range(0, len(pending_tasks), batch_size):
            batch = pending_tasks[i:i + batch_size]
            
            for task in batch:
                state_manager.mark_in_progress(task.task_id)
            
            results = await asyncio.gather(*[
                check_europe_presence(
                    client,
                    task.species_key,
                    settings.gbif.europe_gadm_ids
                )
                for task in batch
            ], return_exceptions=True)
            
            for task, result in zip(batch, results):
                if isinstance(result, Exception):
                    state_manager.mark_failed(
                        task.task_id,
                        str(result),
                        permanent=isinstance(result, PermanentAPIError)
                    )
                elif result.passed:
                    state_manager.mark_success(task.task_id, result.reason)
                    passed_species.append(task.species_key)
                else:
                    state_manager.mark_failed(
                        task.task_id,
                        result.reason,
                        permanent=True
                    )
            
            if (i + batch_size) % 1000 == 0:
                logger.info(f"  Progression: {i + batch_size:,}/{len(pending_tasks):,}")
    
    # 5. Ajouter les espèces déjà validées précédemment
    already_passed = state_manager.get_successful_species(task_type)
    all_passed = set(passed_species) | already_passed
    
    logger.info(f"  {len(all_passed):,} espèces {kingdom} présentes en Europe")
    
    # 6. Créer le Parquet filtré
    if all_passed:
        con = duckdb.connect()
        species_keys_str = ",".join(str(k) for k in all_passed)
        
        con.execute(f"""
            COPY (
                SELECT * FROM '{input_parquet}'
                WHERE species_key IN ({species_keys_str})
            ) TO '{output_parquet}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        con.close()
    
    return len(all_passed)


# =============================================================================
# ORCHESTRATION DU FILTRAGE
# =============================================================================

async def run_filtering(
    state_manager: StateManager,
    backbone_paths: dict[str, Path]
) -> dict[str, Path]:
    """
    Exécute le filtrage smart pour Animalia et Plantae.
    
    Logique:
    - Animalia: Présence en Europe
    - Plantae: Présence en Europe + Page Wikipedia (notoriété)
    
    Returns:
        Dict {kingdom: filtered_parquet_path}
    """
    logger.info("=" * 60)
    logger.info("ÉTAPE 2: Filtrage Smart")
    logger.info("=" * 60)
    
    output_paths = {}
    
    # =========================================================================
    # ANIMALIA: Filtre Europe uniquement
    # =========================================================================
    if "Animalia" in backbone_paths:
        animalia_output = settings.paths.bronze_dir / "species_animalia_europe.parquet"
        count = await filter_by_europe_presence(
            state_manager,
            backbone_paths["Animalia"],
            animalia_output,
            kingdom="Animalia"
        )
        if count > 0:
            output_paths["Animalia"] = animalia_output
    
    # =========================================================================
    # PLANTAE: Filtre Europe PUIS Wikipedia
    # =========================================================================
    if "Plantae" in backbone_paths:
        # Étape 2a: Filtre Europe d'abord
        plantae_europe_output = settings.paths.bronze_dir / "species_plantae_europe.parquet"
        europe_count = await filter_by_europe_presence(
            state_manager,
            backbone_paths["Plantae"],
            plantae_europe_output,
            kingdom="Plantae"
        )
        
        if europe_count > 0:
            # Étape 2b: Filtre Wikipedia sur les plantes européennes
            logger.info("Filtrage Plantae Europe - Notoriété Wikipedia")
            plantae_final_output = settings.paths.bronze_dir / "species_plantae_europe_notable.parquet"
            wiki_count = await filter_plantae_wikipedia(
                state_manager,
                plantae_europe_output,  # Input = plantes Europe
                plantae_final_output
            )
            if wiki_count > 0:
                output_paths["Plantae"] = plantae_final_output
            else:
                # Si aucune plante n'a de page Wikipedia, garder quand même les européennes
                logger.warning("Aucune plante avec page Wikipedia, conservation du filtre Europe seul")
                output_paths["Plantae"] = plantae_europe_output
    
    logger.info("Filtrage terminé")
    return output_paths


if __name__ == "__main__":
    import asyncio
    logging.basicConfig(level=logging.INFO)
    
    from config import ensure_directories
    ensure_directories()
    
    state_manager = StateManager(settings.paths.state_db_path)
    
    # Test avec données existantes
    backbone_paths = {
        "Animalia": settings.paths.bronze_dir / "species_animalia_raw.parquet",
        "Plantae": settings.paths.bronze_dir / "species_plantae_raw.parquet"
    }
    
    asyncio.run(run_filtering(state_manager, backbone_paths))
