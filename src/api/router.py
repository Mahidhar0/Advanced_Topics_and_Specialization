import time
import logging
from typing import Dict, Any
from fastapi import APIRouter, HTTPException, status, Request, Response
from fastapi.responses import HTMLResponse
from src.models.event import EventPayload
from src.services.factory import EventFactory
from src.services.pipeline import pipeline
from src.services.strategy import FastProcessingStrategy, ThoroughProcessingStrategy, AggregatingProcessingStrategy
from src.database.db import db_manager
from src.cache.memory_cache import cached
from src.monitoring.metrics import metrics_collector

logger = logging.getLogger(__name__)
router = APIRouter()

@router.post("/events", status_code=status.HTTP_202_ACCEPTED)
async def ingest_event(payload: Dict[str, Any]):
    """
    Ingest a new analytics event.
    Parses and validates payload using EventFactory and puts it in the async queue.
    """
    start_time = time.time()
    try:
        # Validate event payload using Factory
        event = EventFactory.create_event(payload)
        
        # Enqueue event (non-blocking)
        enqueued = await pipeline.enqueue(event)
        if not enqueued:
            metrics_collector.record_request(time.time() - start_time, is_error=True)
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Ingestion queue is full. Server is under heavy load."
            )
            
        metrics_collector.record_request(time.time() - start_time)
        return {"status": "accepted", "event_id": event.event_id}
        
    except ValueError as e:
        metrics_collector.record_request(time.time() - start_time, is_error=True)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e)
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Unexpected ingestion error: %s", e, exc_info=True)
        metrics_collector.record_request(time.time() - start_time, is_error=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal ingestion error."
        )

@router.get("/analytics/summary")
@cached(ttl=5)  # Cache summary database query results for 5 seconds
async def get_analytics_summary():
    """
    Retrieve database analytics summary.
    This query is cached to prevent database hammer.
    """
    start_time = time.time()
    try:
        summary = await db_manager.get_analytics_summary()
        metrics_collector.record_db_query(time.time() - start_time)
        return summary
    except Exception as e:
        logger.error("Failed to fetch analytics summary: %s", e)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Error retrieving analytics data."
        )

@router.post("/config/strategy")
async def update_processing_strategy(strategy_name: str):
    """
    Change processing strategy at runtime.
    Valid choices: 'fast', 'thorough', 'aggregating'
    """
    if strategy_name == "fast":
        pipeline.set_strategy(FastProcessingStrategy())
    elif strategy_name == "thorough":
        pipeline.set_strategy(ThoroughProcessingStrategy())
    elif strategy_name == "aggregating":
        pipeline.set_strategy(AggregatingProcessingStrategy())
    else:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid strategy. Options: 'fast', 'thorough', 'aggregating'."
        )
    return {"status": "success", "active_strategy": strategy_name}

@router.get("/metrics")
async def get_system_metrics():
    """Endpoint to fetch raw system and application performance metrics."""
    return metrics_collector.get_system_metrics()

@router.get("/health")
async def health_check():
    """Service health state check."""
    return {"status": "healthy", "timestamp": time.time()}

@router.get("/dashboard", response_class=HTMLResponse)
async def serve_dashboard():
    """Serve a premium, responsive system monitoring dashboard."""
    html_content = """
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Analytics Engine Dashboard</title>
        <link href="https://fonts.googleapis.com/css2?family=Outfit:wght@300;400;600;700&display=swap" rel="stylesheet">
        <style>
            :root {
                --bg-primary: #0b0f19;
                --bg-secondary: #131b2e;
                --card-bg: rgba(20, 30, 54, 0.6);
                --card-border: rgba(255, 255, 255, 0.08);
                --text-primary: #f3f4f6;
                --text-secondary: #9ca3af;
                --accent-blue: #3b82f6;
                --accent-green: #10b981;
                --accent-purple: #8b5cf6;
                --accent-red: #ef4444;
                --glow-color: rgba(59, 130, 246, 0.15);
            }
            * {
                box-sizing: border-box;
                margin: 0;
                padding: 0;
            }
            body {
                font-family: 'Outfit', sans-serif;
                background-color: var(--bg-primary);
                color: var(--text-primary);
                min-height: 100vh;
                padding: 2rem;
                overflow-x: hidden;
            }
            header {
                display: flex;
                justify-content: space-between;
                align-items: center;
                margin-bottom: 2rem;
                border-bottom: 1px solid var(--card-border);
                padding-bottom: 1rem;
            }
            header h1 {
                font-size: 2rem;
                font-weight: 700;
                background: linear-gradient(135deg, #60a5fa, #c084fc);
                -webkit-background-clip: text;
                -webkit-text-fill-color: transparent;
            }
            .badge {
                background-color: rgba(16, 185, 129, 0.15);
                color: var(--accent-green);
                padding: 0.4rem 1rem;
                border-radius: 20px;
                font-weight: 600;
                font-size: 0.85rem;
                border: 1px solid rgba(16, 185, 129, 0.2);
            }
            .grid-4 {
                display: grid;
                grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
                gap: 1.5rem;
                margin-bottom: 2rem;
            }
            .card {
                background: var(--card-bg);
                backdrop-filter: blur(10px);
                border: 1px solid var(--card-border);
                border-radius: 16px;
                padding: 1.5rem;
                transition: transform 0.3s ease, border-color 0.3s ease;
                box-shadow: 0 4px 30px rgba(0, 0, 0, 0.2);
            }
            .card:hover {
                transform: translateY(-4px);
                border-color: rgba(59, 130, 246, 0.3);
            }
            .card-title {
                font-size: 0.9rem;
                color: var(--text-secondary);
                text-transform: uppercase;
                letter-spacing: 1px;
                margin-bottom: 0.5rem;
            }
            .card-value {
                font-size: 2rem;
                font-weight: 700;
                margin-bottom: 0.5rem;
            }
            .card-value.blue { color: var(--accent-blue); }
            .card-value.green { color: var(--accent-green); }
            .card-value.purple { color: var(--accent-purple); }
            .card-value.red { color: var(--accent-red); }
            
            .card-subtext {
                font-size: 0.8rem;
                color: var(--text-secondary);
            }
            .dashboard-sections {
                display: grid;
                grid-template-columns: 2fr 1fr;
                gap: 1.5rem;
            }
            @media (max-width: 900px) {
                .dashboard-sections {
                    grid-template-columns: 1fr;
                }
            }
            .panel {
                background: var(--card-bg);
                border: 1px solid var(--card-border);
                border-radius: 16px;
                padding: 1.5rem;
                margin-bottom: 1.5rem;
            }
            .panel h2 {
                font-size: 1.25rem;
                margin-bottom: 1.25rem;
                border-left: 4px solid var(--accent-blue);
                padding-left: 0.75rem;
            }
            .list-item {
                display: flex;
                justify-content: space-between;
                padding: 0.75rem 0;
                border-bottom: 1px solid rgba(255, 255, 255, 0.05);
            }
            .list-item:last-child {
                border-bottom: none;
            }
            .list-item-label {
                color: var(--text-secondary);
            }
            .list-item-value {
                font-weight: 600;
            }
            .bar-container {
                width: 100%;
                background-color: rgba(255, 255, 255, 0.05);
                height: 8px;
                border-radius: 4px;
                margin-top: 0.5rem;
                overflow: hidden;
            }
            .bar-fill {
                height: 100%;
                background: linear-gradient(90deg, var(--accent-blue), var(--accent-purple));
                width: 0%;
                transition: width 0.5s ease;
            }
            .flex-buttons {
                display: flex;
                gap: 0.5rem;
                margin-top: 1rem;
            }
            button {
                background-color: rgba(59, 130, 246, 0.1);
                color: var(--accent-blue);
                border: 1px solid rgba(59, 130, 246, 0.2);
                padding: 0.5rem 1rem;
                border-radius: 8px;
                cursor: pointer;
                font-weight: 600;
                transition: all 0.2s ease;
                font-family: inherit;
            }
            button:hover {
                background-color: var(--accent-blue);
                color: #ffffff;
            }
            button.active {
                background-color: var(--accent-blue);
                color: #ffffff;
                box-shadow: 0 0 10px rgba(59, 130, 246, 0.4);
            }
        </style>
    </head>
    <body>
        <header>
            <div>
                <h1>Analytics Engine Performance Dashboard</h1>
                <p style="font-size:0.9rem; color: var(--text-secondary); margin-top: 0.25rem;">Real-time metrics & concurrency dashboard</p>
            </div>
            <div id="connection-status" class="badge">SYSTEM ONLINE</div>
        </header>

        <!-- Main Stats Grid -->
        <div class="grid-4">
            <div class="card">
                <div class="card-title">Throughput</div>
                <div id="throughput-val" class="card-value blue">0 req/sec</div>
                <div id="request-total" class="card-subtext">Total requests: 0</div>
            </div>
            <div class="card">
                <div class="card-title">P95 Latency</div>
                <div id="latency-val" class="card-value purple">0.0 ms</div>
                <div id="latency-avg" class="card-subtext">Avg latency: 0.0 ms</div>
            </div>
            <div class="card">
                <div class="card-title">Queue Depth</div>
                <div id="queue-val" class="card-value green">0</div>
                <div id="queue-db" class="card-subtext">DB write queue: 0</div>
            </div>
            <div class="card">
                <div class="card-title">DB Success Rate</div>
                <div id="db-status-val" class="card-value green">100.0%</div>
                <div id="db-total" class="card-subtext">DB written: 0</div>
            </div>
        </div>

        <div class="dashboard-sections">
            <div>
                <!-- Pipeline & Concurrency Metrics -->
                <div class="panel">
                    <h2>Concurrency & Pipeline Statistics</h2>
                    <div class="list-item">
                        <span class="list-item-label">Ingested Events</span>
                        <span id="pipeline-ingested" class="list-item-value">0</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">Processed Events</span>
                        <span id="pipeline-processed" class="list-item-value">0</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">Dropped Events (Queue Full)</span>
                        <span id="pipeline-dropped" class="list-item-value">0</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">Active Async Tasks</span>
                        <span id="system-tasks" class="list-item-value">0</span>
                    </div>
                </div>

                <!-- Caching Performance -->
                <div class="panel">
                    <h2>Cache Performance (LRU In-Memory Cache)</h2>
                    <div class="list-item">
                        <span class="list-item-label">Cache Hit Ratio</span>
                        <span id="cache-ratio" class="list-item-value">0%</span>
                    </div>
                    <div class="bar-container">
                        <div id="cache-bar" class="bar-fill"></div>
                    </div>
                    <div class="list-item" style="margin-top: 1rem;">
                        <span class="list-item-label">Cache Size / Capacity</span>
                        <span id="cache-size" class="list-item-value">0 / 0</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">Cache Hits</span>
                        <span id="cache-hits" class="list-item-value">0</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">Cache Misses</span>
                        <span id="cache-misses" class="list-item-value">0</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">Cache Evictions</span>
                        <span id="cache-eviction" class="list-item-value">0</span>
                    </div>
                </div>
            </div>

            <div>
                <!-- System Diagnostics -->
                <div class="panel">
                    <h2>System Diagnostics</h2>
                    <div class="list-item">
                        <span class="list-item-label">CPU Usage</span>
                        <span id="sys-cpu" class="list-item-value">0%</span>
                    </div>
                    <div class="bar-container">
                        <div id="cpu-bar" class="bar-fill" style="background: var(--accent-purple);"></div>
                    </div>
                    <div class="list-item" style="margin-top: 1rem;">
                        <span class="list-item-label">Memory Usage</span>
                        <span id="sys-mem" class="list-item-value">0 MB</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">Thread Count</span>
                        <span id="sys-threads" class="list-item-value">0</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">Uptime</span>
                        <span id="sys-uptime" class="list-item-value">0s</span>
                    </div>
                </div>

                <!-- Database Metrics -->
                <div class="panel">
                    <h2>Database Stats (Async SQLite WAL)</h2>
                    <div class="list-item">
                        <span class="list-item-label">Total Queries</span>
                        <span id="db-queries" class="list-item-value">0</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">Avg Query Time</span>
                        <span id="db-query-time" class="list-item-value">0.0 ms</span>
                    </div>
                    <div class="list-item">
                        <span class="list-item-label">P50 Query Time</span>
                        <span id="db-query-p50" class="list-item-value">0.0 ms</span>
                    </div>
                </div>

                <!-- Strategy Control -->
                <div class="panel">
                    <h2>Active Strategy</h2>
                    <div id="current-strategy-badge" style="font-weight:700; color:var(--accent-blue); text-transform:uppercase; margin-bottom:0.5rem;">Fast Ingestion</div>
                    <p class="list-item-label" style="font-size:0.85rem;">Modify parsing and validation complexity on the fly:</p>
                    <div class="flex-buttons">
                        <button id="btn-fast" onclick="setStrategy('fast')" class="active">FAST</button>
                        <button id="btn-thorough" onclick="setStrategy('thorough')">THOUGH</button>
                        <button id="btn-aggregating" onclick="setStrategy('aggregating')">BATCH</button>
                    </div>
                </div>
            </div>
        </div>

        <script>
            let lastReqCount = 0;
            let lastTime = Date.now();
            let activeStrategy = 'fast';

            async function setStrategy(name) {
                try {
                    await fetch(`/api/v1/config/strategy?strategy_name=${name}`, { method: 'POST' });
                    activeStrategy = name;
                    document.querySelectorAll('.flex-buttons button').forEach(b => b.classList.remove('active'));
                    document.getElementById(`btn-${name}`).classList.add('active');
                    document.getElementById('current-strategy-badge').innerText = name + ' Ingestion';
                } catch (e) {
                    console.error("Failed to update strategy", e);
                }
            }

            async function updateStats() {
                try {
                    const res = await fetch('/api/v1/metrics');
                    if (!res.ok) throw new Error("Metrics offline");
                    const data = await res.json();
                    
                    document.getElementById('connection-status').innerText = "SYSTEM ONLINE";
                    document.getElementById('connection-status').style.color = "var(--accent-green)";
                    document.getElementById('connection-status').style.backgroundColor = "rgba(16, 185, 129, 0.15)";
                    
                    // Request Throughput calculation
                    const now = Date.now();
                    const deltaSec = (now - lastTime) / 1000;
                    const requestsDelta = data.api_metrics.total_requests - lastReqCount;
                    const rps = deltaSec > 0 ? (requestsDelta / deltaSec).toFixed(1) : 0.0;
                    
                    lastReqCount = data.api_metrics.total_requests;
                    lastTime = now;
                    
                    document.getElementById('throughput-val').innerText = `${rps} req/sec`;
                    document.getElementById('request-total').innerText = `Total requests: ${data.api_metrics.total_requests}`;
                    
                    // Latency
                    document.getElementById('latency-val').innerText = `${data.api_metrics.p95_latency_ms} ms`;
                    document.getElementById('latency-avg').innerText = `Avg latency: ${data.api_metrics.avg_latency_ms} ms`;
                    
                    // Queues
                    document.getElementById('queue-val').innerText = data.pipeline_metrics.active_queue_depth;
                    document.getElementById('queue-db').innerText = `DB write queue: ${data.pipeline_metrics.db_queue_depth}`;
                    
                    // DB status
                    document.getElementById('db-total').innerText = `DB written: ${data.pipeline_metrics.written_to_db}`;
                    
                    // Pipeline Details
                    document.getElementById('pipeline-ingested').innerText = data.pipeline_metrics.ingested;
                    document.getElementById('pipeline-processed').innerText = data.pipeline_metrics.processed;
                    document.getElementById('pipeline-dropped').innerText = data.pipeline_metrics.dropped;
                    document.getElementById('system-tasks').innerText = data.system_resources.active_async_tasks;
                    
                    // Cache
                    document.getElementById('cache-ratio').innerText = `${data.cache_metrics.hit_ratio_percent}%`;
                    document.getElementById('cache-bar').style.width = `${data.cache_metrics.hit_ratio_percent}%`;
                    document.getElementById('cache-size').innerText = `${data.cache_metrics.size} / ${data.cache_metrics.capacity}`;
                    document.getElementById('cache-hits').innerText = data.cache_metrics.hits;
                    document.getElementById('cache-misses').innerText = data.cache_metrics.misses;
                    document.getElementById('cache-eviction').innerText = data.cache_metrics.evictions;
                    
                    // System resources
                    document.getElementById('sys-cpu').innerText = `${data.system_resources.cpu_usage_percent}%`;
                    document.getElementById('cpu-bar').style.width = `${data.system_resources.cpu_usage_percent}%`;
                    document.getElementById('sys-mem').innerText = `${data.system_resources.memory_rss_mb} MB`;
                    document.getElementById('sys-threads').innerText = data.system_resources.thread_count;
                    document.getElementById('sys-uptime').innerText = `${data.uptime_seconds}s`;
                    
                    // Database metrics
                    document.getElementById('db-queries').innerText = data.database_metrics.total_queries;
                    document.getElementById('db-query-time').innerText = `${data.database_metrics.avg_query_time_ms} ms`;
                    document.getElementById('db-query-p50').innerText = `${data.database_metrics.p50_query_time_ms} ms`;
                    
                } catch (e) {
                    console.error("Dashboard poll failed", e);
                    document.getElementById('connection-status').innerText = "DISCONNECTED";
                    document.getElementById('connection-status').style.color = "var(--accent-red)";
                    document.getElementById('connection-status').style.backgroundColor = "rgba(239, 68, 68, 0.15)";
                }
            }
            
            // Poll metrics every 1 second
            setInterval(updateStats, 1000);
            updateStats();
        </script>
    </body>
    </html>
    """
    return HTMLResponse(content=html_content, status_code=200)
