# Pipeline ETL Bronze - Biodiversité

Pipeline d'ingestion de données sur la biodiversité mondiale (Animalia & Plantae) pour alimenter un Assistant IA.

## 🎯 Objectif

Constituer un catalogue d'espèces documenté avec:
- **Animalia**: Espèces présentes en Europe
- **Plantae**: Espèces ayant une notoriété suffisante (page Wikipedia)

## 📊 Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         PIPELINE BRONZE (Ingestion)                      │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  ┌──────────────┐     ┌──────────────────┐     ┌───────────────────┐   │
│  │ GBIF Backbone│────▶│ Filtrage Initial │────▶│ Split par Royaume │   │
│  │  (Taxon.tsv) │     │ (Rang/Statut)    │     │                   │   │
│  └──────────────┘     └──────────────────┘     └─────────┬─────────┘   │
│                                                          │              │
│                         ┌────────────────────────────────┴───┐          │
│                         │                                    │          │
│                         ▼                                    ▼          │
│                  ┌────────────┐                       ┌────────────┐    │
│                  │  ANIMALIA  │                       │  PLANTAE   │    │
│                  └─────┬──────┘                       └─────┬──────┘    │
│                        │                                    │           │
│                        ▼                                    ▼           │
│              ┌─────────────────┐                  ┌─────────────────┐   │
│              │ Check Europe    │                  │ Check Wikipedia │   │
│              │ (GBIF API)      │                  │ (MediaWiki API) │   │
│              └────────┬────────┘                  └────────┬────────┘   │
│                       │                                    │            │
│                       └───────────────┬────────────────────┘            │
│                                       ▼                                 │
│                            ┌─────────────────────┐                      │
│                            │   ENRICHISSEMENT    │                      │
│                            │ • Wikipedia HTML    │                      │
│                            │ • GBIF Media/Desc   │                      │
│                            └──────────┬──────────┘                      │
│                                       │                                 │
│                                       ▼                                 │
│                              ┌─────────────────┐                        │
│                              │  Parquet Files  │                        │
│                              │  (Bronze Layer) │                        │
│                              └─────────────────┘                        │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────┘
```

## 🛡️ Robustesse

### Idempotence & Reprise
- **Base SQLite** pour tracker l'état de chaque tâche
- Statuts: `PENDING` → `IN_PROGRESS` → `SUCCESS` | `FAILED_PERMANENT` | `FAILED_RETRY`
- Au redémarrage: reprend là où ça s'est arrêté
- Pas de re-traitement des succès, pas de retry infini des échecs définitifs

### Anti-Ban API
- **Rate Limiting** via `aiolimiter` (token bucket algorithm)
- **Sémaphores** pour limiter la concurrence
- **Retries exponentiels** via `tenacity`
- **User-Agent** obligatoire pour MediaWiki
- Distinction 429/5xx (retry) vs 404/400 (échec permanent)

### Intégrité des Données
- **Écritures atomiques** (temp file + rename)
- Pas de fichier corrompu même en cas de crash
- Validation des Parquet à la lecture

## 🚀 Installation

### Cloner depuis GitHub
```bash
git clone https://github.com/VOTRE_USER/biodiversity-etl.git
cd biodiversity-etl
```

### Créer l'environnement virtuel
```bash
# Windows
python -m venv venv
venv\Scripts\activate

# Linux/Mac
python3 -m venv venv
source venv/bin/activate
```

### Installer les dépendances
```bash
pip install -r requirements.txt
```

### Configurer
```bash
# Copier le fichier d'exemple
cp .env.example .env   # Linux/Mac
copy .env.example .env # Windows

# IMPORTANT: Éditer .env et personnaliser le User-Agent avec votre email
# BIODIV_WIKIPEDIA__USER_AGENT="BiodiversityETL/1.0 (votre.email@example.com) Python/aiohttp"
```

## 💻 Usage

### Exécution complète
```bash
python main.py
```

### Mode test (échantillon limité)
```bash
python main.py --sample 500
```

### Reprise après interruption
```bash
python main.py --resume
```

### Voir les statistiques
```bash
python main.py --stats
```

### Reset complet
```bash
python main.py --reset
```

## 📁 Structure du Projet

```
biodiversity-etl/
├── config/
│   ├── __init__.py
│   └── settings.py          # Configuration Pydantic
├── etl/
│   ├── __init__.py
│   ├── core/
│   │   ├── __init__.py
│   │   ├── state_manager.py # Tracking SQLite (idempotence)
│   │   ├── http_client.py   # Client HTTP robuste
│   │   └── io_utils.py      # Écritures atomiques
│   └── pipelines/
│       ├── __init__.py
│       ├── backbone_ingestion.py  # Étape 1
│       ├── filtering.py           # Étape 2
│       └── enrichment.py          # Étape 3
├── data/
│   ├── raw/                 # Données brutes (Taxon.tsv)
│   ├── bronze/              # Sortie (Parquet)
│   └── state/               # Base SQLite d'état
├── logs/                    # Logs quotidiens
├── main.py                  # Orchestrateur
├── requirements.txt
├── .env.example
└── README.md
```

## 📦 Fichiers de Sortie

| Fichier | Description |
|---------|-------------|
| `species_animalia_raw.parquet` | Toutes les espèces Animalia (post-filtrage taxonomique) |
| `species_plantae_raw.parquet` | Toutes les espèces Plantae (post-filtrage taxonomique) |
| `species_animalia_europe.parquet` | Animalia présents en Europe |
| `species_plantae_notable.parquet` | Plantae avec page Wikipedia |
| `enriched_wikipedia.parquet` | Contenu Wikipedia (HTML, extraits, catégories) |
| `enriched_gbif_media.parquet` | Médias GBIF (images, descriptions, noms vernaculaires) |

## ⚙️ Configuration

Variables d'environnement (préfixe `BIODIV_`):

| Variable | Défaut | Description |
|----------|--------|-------------|
| `RATE_LIMITS__WIKI_REQUESTS_PER_SECOND` | 1.0 | Requêtes/sec Wikipedia (NE PAS AUGMENTER) |
| `RATE_LIMITS__GBIF_REQUESTS_PER_SECOND` | 10.0 | Requêtes/sec GBIF |
| `RETRY__MAX_RETRIES` | 5 | Tentatives max sur erreur temporaire |
| `SAMPLE_SIZE` | null | Limite pour tests |
| `WIKIPEDIA__USER_AGENT` | ... | **OBLIGATOIRE** - Personnaliser avec email |

## 🔧 Dépendances Clés

| Package | Rôle |
|---------|------|
| `aiohttp` | Client HTTP asynchrone |
| `aiolimiter` | Rate limiting (token bucket) |
| `tenacity` | Retries avec backoff exponentiel |
| `duckdb` | SQL in-memory ultra-rapide |
| `pyarrow` | Lecture/écriture Parquet |
| `pydantic-settings` | Configuration typée avec .env |

## 📈 Monitoring

Le pipeline affiche des statistiques en temps réel:

```
STATISTIQUES DU PIPELINE
======================================================================

EUROPE_CHECK
  Total:              12,345
  ✓ Succès:            8,901 (72.1%)
  ⏳ En attente:           0
  🔄 À réessayer:         12
  ✗ Échec final:       3,432

WIKI_CHECK
  Total:              45,678
  ✓ Succès:           15,234 (33.4%)
  ...
```

## ⚠️ Points d'Attention

1. **User-Agent MediaWiki**: Obligatoire, avec email de contact valide
2. **Rate Limiting Wikipedia**: 1 req/sec max, risque de ban sinon
3. **Espace Disque**: Le backbone GBIF fait ~2GB compressé
4. **Mémoire**: DuckDB gère bien les gros fichiers, mais surveiller avec `--sample` d'abord

## 📄 Licence

MIT
