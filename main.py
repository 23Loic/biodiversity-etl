#!/usr/bin/env python3
"""
Orchestrateur du Pipeline ETL Bronze - Biodiversité

Ce script pilote l'exécution complète du pipeline avec:
- Reprise automatique après interruption
- Logging structuré
- Rapport de progression
- Mode debug/échantillonnage

Usage:
    python main.py                    # Exécution complète
    python main.py --sample 1000      # Mode test avec 1000 espèces
    python main.py --resume           # Reprise forcée (skip étape 1)
    python main.py --stats            # Afficher les statistiques
    python main.py --reset            # Reset complet de l'état
"""

import asyncio
import argparse
import logging
import sys
from datetime import datetime
from pathlib import Path

# Ajouter le répertoire parent au path
sys.path.insert(0, str(Path(__file__).parent))

from config import settings, ensure_directories
from etl.core import StateManager, TaskType, TaskStatus
from etl.pipelines import run_backbone_ingestion, run_filtering, run_enrichment


# Configuration du logging
def setup_logging(debug: bool = False):
    """Configure le logging avec fichier rotatif"""
    level = logging.DEBUG if debug else logging.INFO
    
    # Format
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)-20s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    
    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(level)
    console_handler.setFormatter(formatter)
    
    # File handler
    log_file = settings.paths.logs_dir / f"pipeline_{datetime.now():%Y%m%d}.log"
    log_file.parent.mkdir(parents=True, exist_ok=True)
    
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(formatter)
    
    # Root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)
    root_logger.addHandler(console_handler)
    root_logger.addHandler(file_handler)
    
    # Réduire le bruit des libs externes
    logging.getLogger("aiohttp").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    
    return logging.getLogger("main")


def print_stats(state_manager: StateManager):
    """Affiche les statistiques détaillées du pipeline"""
    print("\n" + "=" * 70)
    print("STATISTIQUES DU PIPELINE")
    print("=" * 70)
    
    stats = state_manager.get_stats()
    
    if not stats:
        print("\nAucune tâche enregistrée.")
        print("=" * 70 + "\n")
        return
    
    for task_type, status_counts in stats.items():
        total = sum(status_counts.values())
        success = status_counts.get(TaskStatus.SUCCESS.value, 0)
        pending = status_counts.get(TaskStatus.PENDING.value, 0)
        failed_perm = status_counts.get(TaskStatus.FAILED_PERMANENT.value, 0)
        failed_retry = status_counts.get(TaskStatus.FAILED_RETRY.value, 0)
        in_progress = status_counts.get(TaskStatus.IN_PROGRESS.value, 0)
        
        success_rate = (success / total * 100) if total > 0 else 0
        
        print(f"\n{task_type.upper()}")
        print(f"  Total:           {total:>10,}")
        print(f"  ✓ Succès:        {success:>10,} ({success_rate:.1f}%)")
        print(f"  ⏳ En attente:   {pending:>10,}")
        print(f"  🔄 À réessayer:  {failed_retry:>10,}")
        print(f"  ✗ Échec final:  {failed_perm:>10,}")
        if in_progress > 0:
            print(f"  ⚠️  En cours:     {in_progress:>10,} (probablement interrompu)")
    
    print("\n" + "=" * 70)
    
    # Métadonnées du pipeline
    last_run = state_manager.get_metadata("last_run_start")
    last_complete = state_manager.get_metadata("last_run_complete")
    
    if last_run:
        print(f"Dernière exécution:  {last_run}")
    if last_complete:
        print(f"Dernière complétion: {last_complete}")
    
    print("=" * 70 + "\n")


def print_output_summary(paths: dict[str, Path]):
    """Affiche un résumé des fichiers de sortie"""
    import pyarrow.parquet as pq
    
    print("\n" + "=" * 70)
    print("FICHIERS DE SORTIE")
    print("=" * 70)
    
    for name, path in paths.items():
        if path.exists():
            try:
                metadata = pq.read_metadata(path)
                size_mb = path.stat().st_size / (1024 * 1024)
                print(f"\n{name}:")
                print(f"  Fichier: {path}")
                print(f"  Lignes:  {metadata.num_rows:,}")
                print(f"  Taille:  {size_mb:.2f} MB")
            except Exception as e:
                print(f"\n{name}: Erreur lecture ({e})")
        else:
            print(f"\n{name}: (non généré)")
    
    print("\n" + "=" * 70 + "\n")


async def run_pipeline(
    sample_limit: int | None = None,
    skip_backbone: bool = False,
    force_download: bool = False
):
    """
    Exécute le pipeline complet.
    
    Args:
        sample_limit: Limite d'espèces pour les tests
        skip_backbone: Sauter l'étape 1 (utiliser les données existantes)
        force_download: Forcer le re-téléchargement du backbone
    """
    logger = logging.getLogger("main")
    
    logger.info("=" * 70)
    logger.info("DÉMARRAGE DU PIPELINE ETL BRONZE - BIODIVERSITÉ")
    logger.info("=" * 70)
    
    start_time = datetime.now()
    
    # Initialiser le gestionnaire d'état
    state_manager = StateManager(settings.paths.state_db_path)
    state_manager.set_metadata("last_run_start", start_time.isoformat())
    
    all_outputs = {}
    
    try:
        # =====================================================================
        # ÉTAPE 1: Ingestion du Backbone GBIF
        # =====================================================================
        if not skip_backbone:
            backbone_paths = run_backbone_ingestion(
                force_download=force_download,
                sample_limit=sample_limit
            )
            all_outputs.update({f"backbone_{k.lower()}": v for k, v in backbone_paths.items()})
        else:
            logger.info("Étape 1 ignorée (--resume)")
            backbone_paths = {
                "Animalia": settings.paths.bronze_dir / "species_animalia_raw.parquet",
                "Plantae": settings.paths.bronze_dir / "species_plantae_raw.parquet"
            }
            # Vérifier que les fichiers existent
            for kingdom, path in list(backbone_paths.items()):
                if not path.exists():
                    logger.warning(f"Fichier backbone manquant: {path}")
                    del backbone_paths[kingdom]
        
        if not backbone_paths:
            logger.error("Aucun fichier backbone disponible. Exécutez sans --resume.")
            return
        
        # =====================================================================
        # ÉTAPE 2: Filtrage Smart (Europe/Wikipedia)
        # =====================================================================
        filtered_paths = await run_filtering(state_manager, backbone_paths)
        all_outputs.update({f"filtered_{k.lower()}": v for k, v in filtered_paths.items()})
        
        if not filtered_paths:
            logger.warning("Aucune espèce n'a passé les filtres. Vérifiez les critères.")
            return
        
        # =====================================================================
        # ÉTAPE 3: Enrichissement (Wikipedia HTML + GBIF Media)
        # =====================================================================
        enriched_paths = await run_enrichment(state_manager, filtered_paths)
        all_outputs.update(enriched_paths)
        
        # Marquer comme terminé
        state_manager.set_metadata("last_run_complete", datetime.now().isoformat())
        
        # Résumé final
        elapsed = datetime.now() - start_time
        logger.info("=" * 70)
        logger.info(f"PIPELINE TERMINÉ EN {elapsed}")
        logger.info("=" * 70)
        
        print_stats(state_manager)
        print_output_summary(all_outputs)
        
    except KeyboardInterrupt:
        logger.warning("\n⚠️  Pipeline interrompu par l'utilisateur")
        logger.info("Vous pouvez reprendre avec: python main.py --resume")
        raise
    
    except Exception as e:
        logger.exception(f"Erreur fatale: {e}")
        logger.info("Vous pouvez reprendre avec: python main.py --resume")
        raise


def main():
    """Point d'entrée principal"""
    parser = argparse.ArgumentParser(
        description="Pipeline ETL Bronze - Biodiversité",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  python main.py                    Exécution complète
  python main.py --sample 500       Mode test (500 espèces)
  python main.py --resume           Reprendre après interruption
  python main.py --stats            Voir les statistiques
  python main.py --reset            Réinitialiser l'état
        """
    )
    
    parser.add_argument(
        "--sample", "-s",
        type=int,
        default=None,
        help="Limite d'espèces pour les tests"
    )
    
    parser.add_argument(
        "--resume", "-r",
        action="store_true",
        help="Reprendre en sautant l'étape backbone"
    )
    
    parser.add_argument(
        "--force-download",
        action="store_true",
        help="Forcer le re-téléchargement du backbone"
    )
    
    parser.add_argument(
        "--stats",
        action="store_true",
        help="Afficher les statistiques et quitter"
    )
    
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Réinitialiser l'état du pipeline"
    )
    
    parser.add_argument(
        "--debug", "-d",
        action="store_true",
        help="Mode debug (logging verbeux)"
    )
    
    args = parser.parse_args()
    
    # Setup
    ensure_directories()
    logger = setup_logging(debug=args.debug)
    
    # Mode stats uniquement
    if args.stats:
        state_manager = StateManager(settings.paths.state_db_path)
        print_stats(state_manager)
        return
    
    # Mode reset
    if args.reset:
        db_path = settings.paths.state_db_path
        if db_path.exists():
            confirm = input(f"Supprimer {db_path}? [y/N] ")
            if confirm.lower() == "y":
                db_path.unlink()
                logger.info("État réinitialisé")
            else:
                logger.info("Annulé")
        return
    
    # Exécution du pipeline
    try:
        asyncio.run(
            run_pipeline(
                sample_limit=args.sample,
                skip_backbone=args.resume,
                force_download=args.force_download
            )
        )
    except KeyboardInterrupt:
        sys.exit(130)
    except Exception:
        sys.exit(1)


if __name__ == "__main__":
    main()
