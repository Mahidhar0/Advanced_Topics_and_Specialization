from abc import ABC, abstractmethod
import asyncio
import logging
from typing import Any, Dict
from src.models.event import EventPayload
from src.utils.executor import executor_manager

logger = logging.getLogger(__name__)

class ProcessingStrategy(ABC):
    """
    Strategy Pattern: Interface for executing different data processing logic.
    """
    @abstractmethod
    async def process(self, event: EventPayload) -> Dict[str, Any]:
        """Process the given event and return a status dict."""
        pass

class FastProcessingStrategy(ProcessingStrategy):
    """
    Lightweight and fast strategy. Performs basic formatting and returns immediately.
    Ideal for high-throughput ingestion spikes.
    """
    async def process(self, event: EventPayload) -> Dict[str, Any]:
        # Emulate very fast logic
        await asyncio.sleep(0.001)  # tiny yield
        return {
            "strategy": "fast",
            "event_id": event.event_id,
            "status": "processed"
        }

class ThoroughProcessingStrategy(ProcessingStrategy):
    """
    Heavy and detailed strategy. Simulates complex processing (e.g., fraud checking,
    enriching data, running scoring models) offloaded to ThreadPool.
    """
    def _run_heavy_computation(self, event_dict: Dict[str, Any]) -> Dict[str, Any]:
        # Sync CPU-heavy logic running inside thread pool
        import math
        # Simulate CPU work: calc prime numbers or hash iterations
        val = 0.0
        for i in range(1, 15000):
            val += math.sqrt(i)
        return {
            "computational_score": val,
            "validation_status": "verified"
        }

    async def process(self, event: EventPayload) -> Dict[str, Any]:
        # Offload sync CPU/blocking work to thread executor
        enrichment = await executor_manager.run_in_thread(
            self._run_heavy_computation, 
            event.model_dump()
        )
        return {
            "strategy": "thorough",
            "event_id": event.event_id,
            "status": "enriched",
            "enrichment": enrichment
        }

class AggregatingProcessingStrategy(ProcessingStrategy):
    """
    Processes event and runs aggregate metrics updates.
    """
    async def process(self, event: EventPayload) -> Dict[str, Any]:
        # Custom logic for grouping or batch preparation
        await asyncio.sleep(0.005)
        return {
            "strategy": "aggregating",
            "event_id": event.event_id,
            "status": "aggregated"
        }
