"""
Gestionnaire d'état pour l'idempotence du pipeline.
Utilise SQLite pour tracker l'état de chaque tâche (espèce à traiter).

Stratégie:
- PENDING: À traiter
- IN_PROGRESS: En cours (protection contre crash)
- SUCCESS: Terminé avec succès
- FAILED_PERMANENT: Échec définitif (404, pas de page wiki, etc.)
- FAILED_RETRY: Échec temporaire, peut être réessayé
"""

import sqlite3
import logging
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

logger = logging.getLogger(__name__)


class TaskStatus(str, Enum):
    """Statuts possibles d'une tâche"""
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    SUCCESS = "SUCCESS"
    FAILED_PERMANENT = "FAILED_PERMANENT"
    FAILED_RETRY = "FAILED_RETRY"


class TaskType(str, Enum):
    """Types de tâches dans le pipeline"""
    EUROPE_CHECK = "europe_check"              # Vérification présence en Europe (Animalia)
    EUROPE_CHECK_PLANTAE = "europe_check_plantae"  # Vérification présence en Europe (Plantae)
    WIKI_CHECK = "wiki_check"                  # Vérification page Wikipedia existe
    WIKI_CONTENT = "wiki_content"              # Récupération contenu Wikipedia
    GBIF_MEDIA = "gbif_media"                  # Récupération médias GBIF
    GBIF_DESCRIPTION = "gbif_description"      # Récupération descriptions GBIF


@dataclass
class Task:
    """Représentation d'une tâche"""
    task_id: str
    task_type: str
    species_key: int
    scientific_name: str
    status: TaskStatus
    attempts: int
    last_error: str | None
    result_data: str | None
    created_at: datetime
    updated_at: datetime


class StateManager:
    """
    Gestionnaire d'état SQLite pour le tracking des tâches.
    Thread-safe avec connection pooling.
    """
    
    SCHEMA = """
    CREATE TABLE IF NOT EXISTS tasks (
        task_id TEXT PRIMARY KEY,
        task_type TEXT NOT NULL,
        species_key INTEGER NOT NULL,
        scientific_name TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'PENDING',
        attempts INTEGER DEFAULT 0,
        last_error TEXT,
        result_data TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
    CREATE INDEX IF NOT EXISTS idx_tasks_type_status ON tasks(task_type, status);
    CREATE INDEX IF NOT EXISTS idx_tasks_species ON tasks(species_key);
    
    CREATE TABLE IF NOT EXISTS pipeline_metadata (
        key TEXT PRIMARY KEY,
        value TEXT,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()
    
    def _init_db(self):
        """Initialise le schéma de la base"""
        with self._get_connection() as conn:
            conn.executescript(self.SCHEMA)
            logger.info(f"Base d'état initialisée: {self.db_path}")
    
    @contextmanager
    def _get_connection(self):
        """Context manager pour les connexions SQLite"""
        conn = sqlite3.connect(
            self.db_path,
            timeout=30.0,
            isolation_level="IMMEDIATE"
        )
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    
    @staticmethod
    def make_task_id(task_type: TaskType, species_key: int) -> str:
        """Génère un ID unique pour une tâche"""
        return f"{task_type.value}:{species_key}"
    
    def register_tasks(
        self,
        task_type: TaskType,
        species_list: list[tuple[int, str]],  # (species_key, scientific_name)
        batch_size: int = 1000
    ) -> int:
        """
        Enregistre des tâches en batch (INSERT OR IGNORE pour idempotence).
        Retourne le nombre de nouvelles tâches créées.
        """
        inserted = 0
        
        with self._get_connection() as conn:
            for i in range(0, len(species_list), batch_size):
                batch = species_list[i:i + batch_size]
                data = [
                    (
                        self.make_task_id(task_type, key),
                        task_type.value,
                        key,
                        name,
                        TaskStatus.PENDING.value
                    )
                    for key, name in batch
                ]
                
                cursor = conn.executemany(
                    """
                    INSERT OR IGNORE INTO tasks 
                    (task_id, task_type, species_key, scientific_name, status)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    data
                )
                inserted += cursor.rowcount
        
        logger.info(f"Tâches {task_type.value}: {inserted} nouvelles sur {len(species_list)} total")
        return inserted
    
    def get_pending_tasks(
        self,
        task_type: TaskType,
        limit: int | None = None,
        include_retry: bool = True
    ) -> Iterator[Task]:
        """
        Générateur de tâches à traiter.
        Inclut les PENDING et optionnellement les FAILED_RETRY.
        """
        statuses = [TaskStatus.PENDING.value]
        if include_retry:
            statuses.append(TaskStatus.FAILED_RETRY.value)
        
        placeholders = ",".join("?" * len(statuses))
        query = f"""
            SELECT * FROM tasks 
            WHERE task_type = ? AND status IN ({placeholders})
            ORDER BY attempts ASC, created_at ASC
        """
        if limit:
            query += f" LIMIT {limit}"
        
        with self._get_connection() as conn:
            cursor = conn.execute(query, [task_type.value] + statuses)
            for row in cursor:
                yield Task(
                    task_id=row["task_id"],
                    task_type=row["task_type"],
                    species_key=row["species_key"],
                    scientific_name=row["scientific_name"],
                    status=TaskStatus(row["status"]),
                    attempts=row["attempts"],
                    last_error=row["last_error"],
                    result_data=row["result_data"],
                    created_at=row["created_at"],
                    updated_at=row["updated_at"]
                )
    
    def mark_in_progress(self, task_id: str) -> bool:
        """Marque une tâche comme en cours (protection crash)"""
        with self._get_connection() as conn:
            cursor = conn.execute(
                """
                UPDATE tasks 
                SET status = ?, attempts = attempts + 1, updated_at = CURRENT_TIMESTAMP
                WHERE task_id = ? AND status IN (?, ?)
                """,
                [
                    TaskStatus.IN_PROGRESS.value,
                    task_id,
                    TaskStatus.PENDING.value,
                    TaskStatus.FAILED_RETRY.value
                ]
            )
            return cursor.rowcount > 0
    
    def mark_success(self, task_id: str, result_data: str | None = None):
        """Marque une tâche comme réussie"""
        with self._get_connection() as conn:
            conn.execute(
                """
                UPDATE tasks 
                SET status = ?, result_data = ?, last_error = NULL, 
                    updated_at = CURRENT_TIMESTAMP
                WHERE task_id = ?
                """,
                [TaskStatus.SUCCESS.value, result_data, task_id]
            )
    
    def mark_failed(
        self,
        task_id: str,
        error: str,
        permanent: bool = False,
        max_retries: int = 5
    ):
        """
        Marque une tâche comme échouée.
        - permanent=True: Ne jamais réessayer (404, etc.)
        - permanent=False: Réessayer si attempts < max_retries
        """
        with self._get_connection() as conn:
            # Récupérer le nombre de tentatives actuel
            row = conn.execute(
                "SELECT attempts FROM tasks WHERE task_id = ?",
                [task_id]
            ).fetchone()
            
            if permanent or (row and row["attempts"] >= max_retries):
                status = TaskStatus.FAILED_PERMANENT
            else:
                status = TaskStatus.FAILED_RETRY
            
            conn.execute(
                """
                UPDATE tasks 
                SET status = ?, last_error = ?, updated_at = CURRENT_TIMESTAMP
                WHERE task_id = ?
                """,
                [status.value, error[:500], task_id]  # Tronquer erreur
            )
    
    def reset_stale_in_progress(self, older_than_minutes: int = 30):
        """
        Remet en PENDING les tâches IN_PROGRESS depuis trop longtemps.
        Utile après un crash.
        """
        with self._get_connection() as conn:
            cursor = conn.execute(
                """
                UPDATE tasks 
                SET status = ?
                WHERE status = ? 
                AND datetime(updated_at) < datetime('now', ?)
                """,
                [
                    TaskStatus.PENDING.value,
                    TaskStatus.IN_PROGRESS.value,
                    f"-{older_than_minutes} minutes"
                ]
            )
            if cursor.rowcount > 0:
                logger.warning(f"Reset {cursor.rowcount} tâches bloquées en IN_PROGRESS")
    
    def get_stats(self, task_type: TaskType | None = None) -> dict:
        """Statistiques d'avancement"""
        with self._get_connection() as conn:
            if task_type:
                where_clause = "WHERE task_type = ?"
                params = [task_type.value]
            else:
                where_clause = ""
                params = []
            
            cursor = conn.execute(
                f"""
                SELECT 
                    task_type,
                    status,
                    COUNT(*) as count
                FROM tasks
                {where_clause}
                GROUP BY task_type, status
                """,
                params
            )
            
            stats = {}
            for row in cursor:
                tt = row["task_type"]
                if tt not in stats:
                    stats[tt] = {}
                stats[tt][row["status"]] = row["count"]
            
            return stats
    
    def get_successful_species(self, task_type: TaskType) -> set[int]:
        """Retourne les species_key ayant réussi pour un type de tâche"""
        with self._get_connection() as conn:
            cursor = conn.execute(
                """
                SELECT species_key FROM tasks 
                WHERE task_type = ? AND status = ?
                """,
                [task_type.value, TaskStatus.SUCCESS.value]
            )
            return {row["species_key"] for row in cursor}
    
    def set_metadata(self, key: str, value: str):
        """Stocke une métadonnée du pipeline"""
        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO pipeline_metadata (key, value, updated_at)
                VALUES (?, ?, CURRENT_TIMESTAMP)
                """,
                [key, value]
            )
    
    def get_metadata(self, key: str) -> str | None:
        """Récupère une métadonnée"""
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT value FROM pipeline_metadata WHERE key = ?",
                [key]
            ).fetchone()
            return row["value"] if row else None
