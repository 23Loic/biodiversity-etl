"""
Utilitaires pour des écritures de fichiers atomiques et sûres.
Garantit qu'aucun fichier corrompu n'est créé en cas de crash.
"""

import os
import tempfile
import logging
from pathlib import Path
from typing import Any
from contextlib import contextmanager

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)


@contextmanager
def atomic_write(target_path: Path, mode: str = "w", suffix: str = ".tmp", encoding: str = "utf-8"):
    """
    Context manager pour écriture atomique.
    Écrit dans un fichier temporaire puis renomme (opération atomique sur la plupart des FS).
    
    Usage:
        with atomic_write(Path("output.txt")) as f:
            f.write("data")
        # Le fichier n'existe QUE si le bloc with se termine sans erreur
    """
    target_path = Path(target_path)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    
    # Créer le fichier temp dans le même répertoire (même filesystem = rename atomique)
    fd, temp_path = tempfile.mkstemp(
        suffix=suffix,
        prefix=f".{target_path.name}.",
        dir=target_path.parent
    )
    temp_path = Path(temp_path)
    
    try:
        # Fermer le fd et rouvrir en mode texte/binaire selon besoin
        os.close(fd)
        
        # Déterminer si mode binaire ou texte
        if "b" in mode:
            with open(temp_path, mode) as f:
                yield f
        else:
            with open(temp_path, mode, encoding=encoding) as f:
                yield f
        
        # Rename atomique
        temp_path.rename(target_path)
        logger.debug(f"Écriture atomique réussie: {target_path}")
        
    except Exception:
        # En cas d'erreur, supprimer le fichier temp
        if temp_path.exists():
            temp_path.unlink()
        raise


def write_parquet_atomic(
    df_or_table: Any,  # DuckDB relation, PyArrow Table, ou Pandas DataFrame
    target_path: Path,
    compression: str = "zstd",
    row_group_size: int = 100_000
):
    """
    Écrit un fichier Parquet de manière atomique.
    Supporte DuckDB relations, PyArrow Tables, et Pandas DataFrames.
    """
    target_path = Path(target_path)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    
    # Fichier temporaire
    temp_path = target_path.with_suffix(".tmp.parquet")
    
    try:
        # Conversion en PyArrow Table si nécessaire
        if hasattr(df_or_table, "arrow"):
            # DuckDB relation
            table = df_or_table.arrow()
        elif hasattr(df_or_table, "to_arrow"):
            # Pandas DataFrame (via PyArrow)
            table = pa.Table.from_pandas(df_or_table)
        elif isinstance(df_or_table, pa.Table):
            table = df_or_table
        else:
            raise TypeError(f"Type non supporté: {type(df_or_table)}")
        
        # Écriture
        pq.write_table(
            table,
            temp_path,
            compression=compression,
            row_group_size=row_group_size,
            write_statistics=True
        )
        
        # Rename atomique
        temp_path.rename(target_path)
        logger.info(f"Parquet écrit: {target_path} ({table.num_rows} lignes)")
        
    except Exception:
        if temp_path.exists():
            temp_path.unlink()
        raise


def append_to_parquet(
    new_data: pa.Table,
    target_path: Path,
    compression: str = "zstd"
):
    """
    Ajoute des données à un fichier Parquet existant.
    Si le fichier n'existe pas, le crée.
    Utilise une stratégie atomique.
    """
    target_path = Path(target_path)
    
    if target_path.exists():
        # Lire l'existant
        existing = pq.read_table(target_path)
        # Concaténer
        combined = pa.concat_tables([existing, new_data])
    else:
        combined = new_data
    
    # Réécriture atomique
    write_parquet_atomic(combined, target_path, compression)


class ParquetBatchWriter:
    """
    Writer qui accumule des lignes et flush périodiquement vers Parquet.
    Garantit l'intégrité même en cas de crash.
    """
    
    def __init__(
        self,
        target_path: Path,
        schema: pa.Schema,
        batch_size: int = 10_000,
        compression: str = "zstd"
    ):
        self.target_path = Path(target_path)
        self.schema = schema
        self.batch_size = batch_size
        self.compression = compression
        
        self._buffer: list[dict] = []
        self._total_written = 0
    
    def add(self, record: dict):
        """Ajoute un enregistrement au buffer"""
        self._buffer.append(record)
        
        if len(self._buffer) >= self.batch_size:
            self.flush()
    
    def flush(self):
        """Écrit le buffer vers le fichier Parquet"""
        if not self._buffer:
            return
        
        # Créer la table PyArrow
        table = pa.Table.from_pylist(self._buffer, schema=self.schema)
        
        # Append atomique
        append_to_parquet(table, self.target_path, self.compression)
        
        self._total_written += len(self._buffer)
        logger.info(f"Flush {len(self._buffer)} lignes -> {self.target_path} (total: {self._total_written})")
        
        self._buffer.clear()
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        # Flush final
        self.flush()
        logger.info(f"ParquetBatchWriter fermé: {self._total_written} lignes totales")


def validate_parquet(path: Path) -> bool:
    """Vérifie qu'un fichier Parquet est valide et lisible"""
    try:
        pq.read_metadata(path)
        return True
    except Exception as e:
        logger.error(f"Parquet invalide {path}: {e}")
        return False
