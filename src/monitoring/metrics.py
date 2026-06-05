import time
import os
import asyncio
from collections import deque
from typing import Dict, Any, List
import psutil
from config.settings import settings
from src.cache.memory_cache import memory_cache

class MetricsCollector:
    _instance = None
    
    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super(MetricsCollector, cls).__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if self._initialized:
            return
            
        self.request_count = 0
        self.error_count = 0
        self.latency_buffer: deque = deque(maxlen=5000)  # Stores latencies in seconds
        
        # Database metrics
        self.db_queries_count = 0
        self.db_query_times: deque = deque(maxlen=1000)
        
        self.process = psutil.Process(os.getpid())
        self._initialized = True

    def record_request(self, duration: float, is_error: bool = False):
        """Record API request latency and error status."""
        self.request_count += 1
        if is_error:
            self.error_count += 1
        self.latency_buffer.append(duration)

    def record_db_query(self, duration: float):
        """Record database query time."""
        self.db_queries_count += 1
        self.db_query_times.append(duration)

    def _calculate_percentile(self, buffer: deque, percentile: float) -> float:
        """Calculate percentile of values in buffer in milliseconds."""
        if not buffer:
            return 0.0
        sorted_buffer = sorted(list(buffer))
        idx = int(len(sorted_buffer) * percentile)
        # return in milliseconds
        return round(sorted_buffer[min(idx, len(sorted_buffer) - 1)] * 1000, 2)

    def get_system_metrics(self) -> Dict[str, Any]:
        """Collect system performance and load metrics."""
        from src.services.pipeline import pipeline
        
        # Latency calculations
        p50 = self._calculate_percentile(self.latency_buffer, 0.50)
        p95 = self._calculate_percentile(self.latency_buffer, 0.95)
        p99 = self._calculate_percentile(self.latency_buffer, 0.99)
        avg_latency = (round(sum(self.latency_buffer) / len(self.latency_buffer) * 1000, 2)) if self.latency_buffer else 0.0

        # DB Query latency calculations
        db_p50 = self._calculate_percentile(self.db_query_times, 0.50)
        db_avg = (round(sum(self.db_query_times) / len(self.db_query_times) * 1000, 2)) if self.db_query_times else 0.0

        # Cache metrics
        cache_stats = memory_cache.get_stats()

        # System resources
        cpu_percent = psutil.cpu_percent(interval=None)
        try:
            mem_info = self.process.memory_info()
            rss_mb = round(mem_info.rss / (1024 * 1024), 2)
        except Exception:
            rss_mb = 0.0
            
        active_tasks = len(asyncio.all_tasks())

        return {
            "timestamp": time.time(),
            "uptime_seconds": round(time.time() - self.process.create_time(), 1),
            "api_metrics": {
                "total_requests": self.request_count,
                "error_rate_percent": round((self.error_count / self.request_count * 100), 2) if self.request_count > 0 else 0.0,
                "avg_latency_ms": avg_latency,
                "p50_latency_ms": p50,
                "p95_latency_ms": p95,
                "p99_latency_ms": p99,
            },
            "pipeline_metrics": {
                "active_queue_depth": pipeline.queue.qsize(),
                "db_queue_depth": pipeline.db_queue.qsize(),
                "ingested": pipeline.ingested_count,
                "processed": pipeline.processed_count,
                "dropped": pipeline.dropped_count,
                "written_to_db": pipeline.db_written_count,
            },
            "cache_metrics": cache_stats,
            "database_metrics": {
                "total_queries": self.db_queries_count,
                "avg_query_time_ms": db_avg,
                "p50_query_time_ms": db_p50
            },
            "system_resources": {
                "cpu_usage_percent": cpu_percent,
                "memory_rss_mb": rss_mb,
                "active_async_tasks": active_tasks,
                "thread_count": self.process.num_threads() if hasattr(self.process, "num_threads") else 1
            }
        }

# Singleton instance
metrics_collector = MetricsCollector()
