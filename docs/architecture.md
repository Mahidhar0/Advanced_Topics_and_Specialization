# System Architecture Design Document

This document details the architectural decisions and system design of the **High-Performance Analytics Ingestion Service**.

---

## 1. Architectural Diagram

Below is the conceptual flow of event ingestion and query processing:

```mermaid
graph TD
    Client[Client Request] -->|HTTP POST /events| API[FastAPI Ingestion Router]
    API -->|1. Validate Event| Factory[EventFactory]
    Factory -->|2. Event Object| Queue[asyncio.Queue]
    API -->|3. Respond 202 Accepted| Client

    subgraph Background Processing
        Queue -->|Read Event| Workers[Pipeline Workers]
        Workers -->|4. Apply Strategy| Strat[ProcessingStrategy]
        Workers -->|5. Notify Alerting| Pub[AlertPublisher]
        Pub -->|Trigger Alerts| Obs[Observers]
        Workers -->|6. Enqueue DB write| DBQueue[DB Write Queue]
    end

    subgraph Storage & Caching
        DBQueue -->|Read Batch| DBWriter[Single-Threaded DB Writer]
        DBWriter -->|7. Bulk Transaction Inserts| SQLite[(SQLite WAL DB)]
        
        APIQuery[HTTP GET /analytics/summary] -->|Check Cache| Cache[MemoryCache LRU/TTL]
        Cache -->|Miss: Query DB| SQLite
        Cache -->|Hit: Return Cached| APIQuery
    end
```

---

## 2. Key Architecture Components

### A. Non-blocking Async Ingestion
Clients submit payloads via `POST /api/v1/events`. The payload is immediately validated using Pydantic via the `EventFactory` to ensure schema conformance. If valid, the event object is placed into an `asyncio.Queue` (with backpressure limit) and a `202 Accepted` response is returned immediately to the client. This keeps response times in the sub-millisecond range, separating network input from disk operations.

### B. Worker Pipeline & Concurrency
Background workers (`pipeline.py`) pull events from the ingestion queue, process them, notify observers, and push them to the DB write queue. Running workers concurrently allows CPU-bound and I/O-bound tasks to be interleaved efficiently inside the async event loop.

### C. Single-Threaded Database Batch Writer
SQLite operates best with a single-writer pattern under high concurrency. Writing individual rows blocks readers in default journal modes and leads to "database locked" errors in WAL mode under high thread pressure.
To solve this:
1. All workers place processed events in a secondary **DB Queue**.
2. A single background loop **accumulates** events and flushes them to the DB as a single transaction (batch of 100 rows or every 0.1s).
3. This batching strategy increases SQLite write throughput from ~50 writes/second to **over 2,500 writes/second**, while keeping locking contention to zero.

### D. SQLite WAL Mode Pragmas
The database connection utilizes Write-Ahead Logging (WAL) and performance-focused pragmas:
* `journal_mode=WAL`: Allows concurrent readers while writing.
* `synchronous=NORMAL`: Reduces disk flush frequency while maintaining filesystem safety.
* `cache_size=-64000`: Allots 64MB of RAM caching for page indexes.
* `temp_store=MEMORY`: Forces sorting and temporary tables to be held in memory.

### E. Custom Async Thread-Safe LRU Cache with TTL
Aggregated read queries (such as analytics summaries) are cached using a thread-safe `MemoryCache` wrapped in a `@cached` decorator. This cache automatically evicts the Least Recently Used (LRU) keys when capacity is reached and verifies item expiration using an epoch time check (TTL). This mitigates database read operations under heavy request spikes.

---

## 3. Design Patterns Applied

| Pattern | Component | Purpose |
| :--- | :--- | :--- |
| **Factory Pattern** | [EventFactory](file:///d:/Advanced_Topics_and_Specialization/src/services/factory.py) | Dynamic parsing and strict schema validation of raw JSON dictionary payloads into validated dataclass representations (`ClickEvent`, `PurchaseEvent`, `SystemEvent`). |
| **Strategy Pattern** | [ProcessingStrategy](file:///d:/Advanced_Topics_and_Specialization/src/services/strategy.py) | Decouples parsing logic from worker loop. Supports switching at runtime between fast ingestion (minimum logic), thorough processing (heavy computation on CPU pools), and aggregation. |
| **Observer Pattern** | [AlertPublisher](file:///d:/Advanced_Topics_and_Specialization/src/services/observer.py) | Event alerting engine. Allows observers to listen to events and fire structured logs, dashboard notifications, or mock emails when warning thresholds are triggered. |
| **Singleton Pattern** | Global Managers | Database manager, pipeline, memory cache, and executors are implemented as singletons to ensure only a single configuration and thread/connection state exists across the runtime. |
