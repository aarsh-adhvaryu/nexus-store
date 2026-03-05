# Nexus Store — Generalized Feature Store (Layer 1)

A production-grade, domain-agnostic feature store built with PySpark and Redis. Nexus Store ingests raw data, computes features via distributed processing, and serves them in real time. It acts as the infrastructure layer that any ML application can plug into — regardless of domain.

**Part of a two-layer ML infrastructure system. See also: [Threat Scoring Engine](https://github.com/aarsh-adhvaryu/threat-scoring-engine)**

---

## Table of Contents
1. [Architecture Overview](#1-architecture-overview)
2. [Tech Stack](#2-tech-stack)
3. [Repository Structure](#3-repository-structure)
4. [Local Setup](#4-local-setup)
5. [Implementation Phases](#5-implementation-phases)
6. [Running the Pipeline](#6-running-the-pipeline)
7. [Running Tests](#7-running-tests)
8. [Docker Services](#8-docker-services)
9. [Environment Variables](#9-environment-variables)
10. [Git Workflow](#10-git-workflow)
11. [What to Push](#11-what-to-push)

---

## 1. Architecture Overview

```
Raw Data (CSV/JSON)
        │
        ▼
┌─────────────────┐
│   DataIngester  │  ← Loads raw data, validates schema
│   (PySpark)     │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ FeatureComputer │  ← Computes features using PySpark transformations
│   (PySpark)     │     e.g. packet_rate, byte_rate, protocol_flags
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  FeatureStore   │  ← Writes features to Redis, reads on demand
│    (Redis)      │     keyed by entity_id (e.g. connection_id, IP)
└─────────────────┘
         │
         ▼
  Available to any downstream ML application (e.g. Threat Scoring Engine)
```

The design is intentionally domain-agnostic. The feature definitions are configurable, meaning this same infrastructure can serve a fraud detection system, a recommendation engine, or any other ML application without changing the core pipeline.

---

## 2. Tech Stack

| Component | Technology | Purpose |
|---|---|---|
| Feature computation | PySpark 3.5.1 | Distributed data processing |
| Feature serving | Redis 7 | Low-latency feature retrieval |
| Containerization | Docker + Compose | Reproducible services |
| Testing | pytest | Unit and integration tests |
| Code quality | black + ruff | Formatting and linting |
| Runtime | Python 3.12 | Application runtime |

---

## 3. Repository Structure

```
nexus-store/
├── src/
│   ├── ingestion/
│   │   ├── __init__.py
│   │   ├── ingester.py        ← DataIngester class (PySpark)
│   │   └── schema.py          ← Schema definitions and validation
│   ├── features/
│   │   ├── __init__.py
│   │   ├── computer.py        ← FeatureComputer class (PySpark)
│   │   └── definitions.py     ← Feature definitions (configurable)
│   ├── store/
│   │   ├── __init__.py
│   │   ├── feature_store.py   ← FeatureStore class (Redis read/write)
│   │   └── redis_client.py    ← Redis connection management
│   ├── utils/
│   │   ├── __init__.py
│   │   └── logger.py          ← Shared logging setup
│   └── pipeline.py            ← Orchestrates ingestion → features → store
│   └── main.py                ← CLI entrypoint
├── tests/
│   ├── conftest.py            ← Shared pytest fixtures
│   ├── test_ingestion.py
│   ├── test_features.py
│   └── test_store.py
├── docker/
│   ├── Dockerfile
│   └── docker-compose.yml     ← Redis service
├── notebooks/
│   └── exploration.ipynb      ← Exploratory analysis (not production code)
├── .env.example               ← Template for environment variables
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 4. Local Setup

### Prerequisites
- WSL2 Ubuntu 24.04 running
- Docker Desktop with WSL2 integration enabled
- Java 17 installed (required for PySpark)
- Shared `.venv` already created in `~/projects/ml-infra/`

### Verify Java is installed
```bash
java -version
# Should show: openjdk version "17.x.x"
```

If not installed:
```bash
sudo apt update && sudo apt install -y openjdk-17-jdk
echo 'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64' >> ~/.bashrc
source ~/.bashrc
```

### Activate shared venv
```bash
cd ~/projects/ml-infra
source .venv/bin/activate
```

### Create .env file (first time only)
```bash
cp nexus-store/.env.example nexus-store/.env
# Edit .env with your values if needed
```

---

## 5. Implementation Phases

Build in this exact order. Do not start Phase 2 until Phase 1 tests pass.

### Phase 1 — Data Ingestion
**Goal:** Load raw network traffic data into a PySpark DataFrame with schema validation.

Files to create:
```
src/ingestion/schema.py       ← Define expected columns and data types
src/ingestion/ingester.py     ← DataIngester class
tests/test_ingestion.py       ← Unit tests
```

Key class:
```python
class DataIngester:
    def load(self, path: str) -> DataFrame
    def validate_schema(self, df: DataFrame) -> bool
```

Done when: `pytest tests/test_ingestion.py` passes.

---

### Phase 2 — Feature Computation
**Goal:** Transform raw DataFrame into a features DataFrame using PySpark.

Files to create:
```
src/features/definitions.py   ← Feature names and computation logic
src/features/computer.py      ← FeatureComputer class
tests/test_features.py        ← Unit tests
```

Key class:
```python
class FeatureComputer:
    def compute(self, df: DataFrame) -> DataFrame
```

Features to compute (network traffic domain):
- `packet_rate` — packets per second
- `byte_rate` — bytes per second
- `avg_packet_size` — mean bytes per packet
- `protocol_flag` — encoded protocol type
- `connection_duration` — session length in seconds

Done when: `pytest tests/test_features.py` passes.

---

### Phase 3 — Feature Store (Redis)
**Goal:** Write computed features to Redis and retrieve them by entity ID.

Files to create:
```
src/store/redis_client.py     ← Redis connection pool
src/store/feature_store.py    ← FeatureStore class
tests/test_store.py           ← Integration tests (requires Redis running)
```

Key class:
```python
class FeatureStore:
    def write(self, entity_id: str, features: dict, ttl: int = 3600)
    def read(self, entity_id: str) -> dict
    def exists(self, entity_id: str) -> bool
```

Redis key pattern: `features:{entity_id}`

Done when: `pytest tests/test_store.py` passes with Redis running.

---

### Phase 4 — Docker Setup
**Goal:** Start Redis with a single `docker compose up` command.

Files to create:
```
docker/docker-compose.yml
docker/Dockerfile             ← For the pipeline runner (optional)
```

docker-compose.yml services:
- `redis` — Redis 7 Alpine on port 6379

Done when: `docker compose up -d` starts Redis and `redis-cli ping` returns PONG.

---

### Phase 5 — Pipeline Orchestration
**Goal:** Connect all phases into a single runnable pipeline.

Files to create:
```
src/pipeline.py               ← Pipeline class connecting all phases
src/main.py                   ← CLI entrypoint
```

Key class:
```python
class Pipeline:
    def run(self, data_path: str)
    # Internally: ingest → compute → store
```

Run command:
```bash
python src/main.py --data data/sample.csv
```

Done when: end-to-end run completes without errors and features are readable from Redis.

---

## 6. Running the Pipeline

```bash
# Make sure Docker services are running first
cd ~/projects/ml-infra/nexus-store
docker compose up -d

# Activate venv
source ~/projects/ml-infra/.venv/bin/activate

# Run the pipeline
python src/main.py --data data/sample.csv

# Verify features were written to Redis
docker exec -it nexus-store-redis-1 redis-cli
> KEYS features:*
> HGETALL features:conn_001
```

---

## 7. Running Tests

```bash
cd ~/projects/ml-infra
source .venv/bin/activate

# Run all nexus-store tests
pytest nexus-store/tests/ -v

# Run a specific test file
pytest nexus-store/tests/test_features.py -v

# Run with coverage report
pytest nexus-store/tests/ --cov=nexus-store/src --cov-report=term-missing
```

---

## 8. Docker Services

```bash
# Start services
cd ~/projects/ml-infra/nexus-store
docker compose up -d

# Check running containers
docker ps

# View Redis logs
docker logs nexus-store-redis-1

# Connect to Redis CLI
docker exec -it nexus-store-redis-1 redis-cli

# Stop services
docker compose down

# Stop and remove volumes (wipes Redis data)
docker compose down -v
```

---

## 9. Environment Variables

Create a `.env` file in the `nexus-store/` directory. Never commit this file.

```bash
# nexus-store/.env

REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_PASSWORD=
REDIS_DB=0
FEATURE_TTL=3600

SPARK_MASTER=local[*]
SPARK_APP_NAME=NexusStore

LOG_LEVEL=INFO
```

Use `.env.example` as the template (this file IS committed to GitHub):
```bash
cp .env.example .env
```

---

## 10. Git Workflow

### Daily commit flow
```bash
cd ~/projects/ml-infra/nexus-store

# Check what changed
git status

# Stage files
git add src/features/computer.py tests/test_features.py

# Commit with descriptive message
git commit -m "feat: add packet rate and byte rate feature computation"

# Push to GitHub
git push origin main
```

### Commit message format
```
feat:     new feature added
fix:      bug fixed
test:     tests added or updated
refactor: code restructured, no behavior change
docker:   docker or infrastructure changes
docs:     documentation updates
chore:    dependency updates, config changes
```

### Feature branch workflow (recommended)
```bash
# Create branch for each phase
git checkout -b feat/phase-1-ingestion

# Work and commit
git add .
git commit -m "feat: implement DataIngester with schema validation"

# Push branch
git push origin feat/phase-1-ingestion

# Open Pull Request on GitHub → merge to main
git checkout main
git pull origin main
```

---

## 11. What to Push

```
✅ PUSH TO GITHUB          ❌ NEVER PUSH
─────────────────────────────────────────
src/                       .venv/
tests/                     .env
docker/                    __pycache__/
notebooks/                 *.pyc
requirements.txt           spark-warehouse/
.env.example               derby.log
.gitignore                 metastore_db/
README.md                  .DS_Store
```

---

*Nexus Store — Layer 1 of the ML Infrastructure project*
*GitHub: https://github.com/aarsh-adhvaryu/nexus-store* 