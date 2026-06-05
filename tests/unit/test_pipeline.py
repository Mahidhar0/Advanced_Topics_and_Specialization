import asyncio
import pytest
import pytest_asyncio
from unittest.mock import AsyncMock, patch
from src.services.pipeline import EventPipeline
from src.services.factory import EventFactory
from src.services.strategy import FastProcessingStrategy

@pytest_asyncio.fixture
async def local_pipeline():
    pipeline = EventPipeline()
    # Reset counts and queues
    pipeline.queue = asyncio.Queue(maxsize=5)
    pipeline.db_queue = asyncio.Queue()
    pipeline.ingested_count = 0
    pipeline.processed_count = 0
    pipeline.dropped_count = 0
    pipeline.db_written_count = 0
    pipeline.strategy = FastProcessingStrategy()
    pipeline.running = False
    return pipeline

@pytest.mark.asyncio
async def test_pipeline_enqueue_and_backpressure(local_pipeline):
    pipeline = local_pipeline
    
    event_data = {
        "event_type": "click",
        "session_id": "session123",
        "target_url": "http://example.com",
        "element_id": "submit-btn",
        "page_load_time_ms": 142.5
    }
    
    # Enqueue up to max capacity (5)
    for _ in range(5):
        event = EventFactory.create_event(event_data)
        success = await pipeline.enqueue(event)
        assert success is True
        
    assert pipeline.queue.qsize() == 5
    assert pipeline.ingested_count == 5
    
    # Enqueue 6th item -> should fail due to backpressure queue capacity
    extra_event = EventFactory.create_event(event_data)
    success = await pipeline.enqueue(extra_event)
    assert success is False
    assert pipeline.dropped_count == 1

@pytest.mark.asyncio
async def test_pipeline_worker_processing(local_pipeline):
    pipeline = local_pipeline
    
    # Mock the DB manager bulk insert so we don't hit disk
    with patch("src.services.pipeline.db_manager.insert_events_batch", new_callable=AsyncMock) as mock_insert:
        mock_insert.return_value = 2
        
        # Enqueue 2 events
        event1 = EventFactory.create_event({
            "event_type": "click",
            "session_id": "session-p1",
            "target_url": "http://a.com",
            "element_id": "btn",
            "page_load_time_ms": 50.0
        })
        event2 = EventFactory.create_event({
            "event_type": "click",
            "session_id": "session-p2",
            "target_url": "http://b.com",
            "element_id": "btn",
            "page_load_time_ms": 60.0
        })
        
        await pipeline.enqueue(event1)
        await pipeline.enqueue(event2)
        
        # Start pipeline background tasks
        await pipeline.start()
        
        # Give workers a brief moment to process
        await asyncio.sleep(0.2)
        
        # Stop pipeline to flush and drain workers
        await pipeline.stop()
        
        assert pipeline.processed_count == 2
        assert mock_insert.called
        assert pipeline.db_written_count == 2
