# High-Performance Analytics Ingestion Engine

A production-ready, highly concurrent event analytics engine built with Python, FastAPI, and async database interfaces. This project illustrates concurrency patterns, custom thread-safe LRU caching with TTL, SQL indexing, Design Patterns, structured metrics collection, and Docker/Kubernetes deployment configurations.

## 📁 Project Structure
```
high_performance_app/
├── src/                      # Source code
│   ├── api/                  # API layer (FastAPI routers, dashboard UI)
│   ├── services/             # Business logic (factory, strategies, observer, pipeline)
│   ├── models/               # Data models (Pydantic validation schemas)
│   ├── utils/                # Utilities (structured logging, executor managers)
│   ├── cache/                # Caching layer (Custom LRU Cache with TTL)
│   ├── database/             # Database operations (SQLAlchemy WAL optimizations)
│   └── monitoring/           # Monitoring tools (metrics collectors, resource stats)
├── tests/                    # Test suite
│   ├── unit/                 # Unit tests (cache, design patterns, pipeline)
│   ├── integration/          # Integration tests (FastAPI client test)
│   └── performance/          # Performance tests (Subprocess engine benchmark)
├── docker/                   # Container configuration (Dockerfile, docker-compose)
├── kubernetes/               # K8s deployment manifests (ConfigMap, Deployment, Service, HPA)
├── docs/                     # Technical documentation (architecture.md, comprehensive_documentation.md)
├── scripts/                  # Helper scripts (PowerShell runners, load generator)
│   ├── generate_load.py      # Active load streaming utility
│   ├── run_tests.ps1         # Coverage test runner
│   └── run_benchmark.ps1     # High-traffic performance runner
├── requirements.txt          # Optimized dependencies
└── README.md                 # Project README
```

---

## ⚡ Key Highlights & Architecture
* **Uvicorn + FastAPI Asynchronous Ingestion**: Validates payloads via `Pydantic` and immediately places them into an in-memory queue, returning a `202 Accepted` response in sub-millisecond speeds.
* **Concurrent Workers**: Decouples network response from storage. Workers drain the queue and run strategy processing concurrently.
* **Batch Transaction DB Writing**: Grouping database insertions in transactions resolves SQLite lock contention, pushing throughput up to **over 2,000 writes/second** in WAL (Write-Ahead Logging) mode.
* **LRU Caching with TTL**: Custom async memory cache stores expensive aggregates, refreshing automatically.
* **Design Patterns**: Strategy Pattern (dynamically swap ingestion engines), Factory Pattern (parse telemetry payloads), Observer Pattern (alerting observers), and Singleton Pattern (reused thread-pools and connection wrappers).
* **Live HTML Monitoring Dashboard**: Built-in glassmorphic dark-mode console served directly by the router at `http://localhost:8000/`.

---

## 🚀 Quick Start & Installation

### 1. Set Up Environment
We recommend Python 3.11+. Clone this repository and install dependencies:
```bash
python -m venv venv
# On Windows
.\venv\Scripts\activate
# On Linux/MacOS
source venv/bin/activate

pip install -r requirements.txt
```

### 2. Run the Web Service & Populate Metrics
Launch the web service using Uvicorn:
```bash
python -m uvicorn src.api.main:app --host 127.0.0.1 --port 8000 --reload
```
Once started:
* **Interactive Live Dashboard**: Open [http://localhost:8000/](http://localhost:8000/) in your web browser.
* **Stream Events Load**: Open a separate terminal and run `python scripts/generate_load.py` to stream artificial traffic and verify dashboard gauges move from `0` to active metrics.
* **API Documentation**: Open [http://localhost:8000/docs](http://localhost:8000/docs) (Swagger UI).
* **Metrics Endpoint**: Fetch metrics from [http://localhost:8000/api/v1/metrics](http://localhost:8000/api/v1/metrics).

### 3. Run Automated Tests
Execute unit and integration tests with code coverage metrics:
```bash
# Using PowerShell helper
.\scripts\run_tests.ps1

# Or run pytest directly
pytest --cov=src tests/ -v
```

### 4. Run Performance Benchmark
Verify latency, cache statistics, and ingestion throughput under concurrent request loads:
```bash
# Using PowerShell helper
.\scripts\run_benchmark.ps1

# Or run python directly
python tests/performance/benchmark.py
```

---

## 🐳 Containerization & Orchestration

### Run via Docker Compose
Build and run the entire ingestion stack inside Docker:
```bash
docker-compose -f docker/docker-compose.yml up --build
```
This runs the service inside a container and mounts a persistent volume for the database.

### Deploy to Kubernetes
Apply the configuration and deployment manifests to your cluster:
```bash
kubectl apply -f kubernetes/configmap.yaml
kubectl apply -f kubernetes/deployment.yaml
kubectl apply -f kubernetes/hpa.yaml
```
This deploys:
1. **ConfigMap**: Injecting environment overrides.
2. **Deployment**: Spinning up a replicated set (3 pods minimum, scaling to 10 pods).
3. **Service**: Exposing the application via ClusterIP.
4. **Horizontal Pod Autoscaler (HPA)**: Automatically scales replicas when target CPU usage exceeds 75%.
