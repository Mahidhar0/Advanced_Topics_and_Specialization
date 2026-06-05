import asyncio
import logging
import time
from typing import List, Dict, Any, Optional
from config.settings import settings
from src.models.event import EventPayload
from src.services.strategy import ProcessingStrategy, FastProcessingStrategy
from src.services.observer import alert_publisher
from src.database.db import db_manager

logger = logging.getLogger(__name__)

class EventPipeline:
    _instance = None
    
    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super(EventPipeline, cls).__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if self._initialized:
            return
            
        self._queue: Optional[asyncio.Queue[EventPayload]] = None
        self._db_queue: Optional[asyncio.Queue[EventPayload]] = None
        
        self.strategy: ProcessingStrategy = FastProcessingStrategy()
        
        self.workers: List[asyncio.Task] = []
        self.db_writer_task: Optional[asyncio.Task] = None
        self.running = False
        
        # Ingestion metrics
        self.ingested_count = 0
        self.processed_count = 0
        self.dropped_count = 0
        self.db_written_count = 0
        
        self._initialized = True

    @property
    def queue(self) -> asyncio.Queue[EventPayload]:
        if self._queue is None:
            self._queue = asyncio.Queue(maxsize=settings.QUEUE_MAX_SIZE)
        return self._queue

    @queue.setter
    def queue(self, value: asyncio.Queue[EventPayload]):
        self._queue = value

    @property
    def db_queue(self) -> asyncio.Queue[EventPayload]:
        if self._db_queue is None:
            self._db_queue = asyncio.Queue()
        return self._db_queue

    @db_queue.setter
    def db_queue(self, value: asyncio.Queue[EventPayload]):
        self._db_queue = value

    def set_strategy(self, strategy: ProcessingStrategy):
        """Allows switching the processing strategy at runtime."""
        logger.info("Switching event processing strategy to %s", strategy.__class__.__name__)
        self.strategy = strategy

    async def enqueue(self, event: EventPayload) -> bool:
        """
        Fast ingestion. Adds event to queue and returns immediately.
        Returns False if the queue is full (backpressure).
        """
        try:
            self.queue.put_nowait(event)
            self.ingested_count += 1
            return True
        except asyncio.QueueFull:
            self.dropped_count += 1
            logger.warning("Pipeline queue is full! Dropped event %s", event.event_id)
            return False

    async def start(self):
        """Starts background worker tasks."""
        if self.running:
            return
            
        # Only create queues if they do not exist (e.g. pre-initialized in test fixtures)
        if self._queue is None:
            self._queue = asyncio.Queue(maxsize=settings.QUEUE_MAX_SIZE)
        if self._db_queue is None:
            self._db_queue = asyncio.Queue()
        
        self.running = True
        
        # Start processing workers
        self.workers = [
            asyncio.create_task(self._worker_loop(i))
            for i in range(settings.PIPELINE_WORKERS)
        ]
        
        # Start DB batch writer
        self.db_writer_task = asyncio.create_task(self._db_batch_writer_loop())
        logger.info("EventPipeline started with %d workers.", settings.PIPELINE_WORKERS)

    async def stop(self):
        """Gracefully shuts down the pipeline, draining queues."""
        logger.info("Stopping EventPipeline...")
        self.running = False
        
        # Cancel workers
        for worker in self.workers:
            worker.cancel()
        if self.workers:
            await asyncio.gather(*self.workers, return_exceptions=True)
            
        # Drain remaining events in db_queue before exiting
        if self.db_writer_task:
            self.db_writer_task.cancel()
            try:
                await self.db_writer_task
            except asyncio.CancelledError:
                pass
                
        # Flush whatever is left in queues to DB
        await self._flush_db_queue()
        logger.info("EventPipeline stopped. Total ingested: %d, processed: %d, written to DB: %d", 
                    self.ingested_count, self.processed_count, self.db_written_count)
        
        # Reset queues to None so they will be recreated on next start() under the active loop
        self._queue = None
        self._db_queue = None

    async def _worker_loop(self, worker_id: int):
        while self.running:
            try:
                event = await self.queue.get()
                
                # Execute strategy
                processing_result = await self.strategy.process(event)
                self.processed_count += 1
                
                # Notify observers
                await alert_publisher.notify(event, processing_result)
                
                # Enqueue for DB writing
                await self.db_queue.put(event)
                
                self.queue.task_done()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Error in pipeline worker %d: %s", worker_id, e, exc_info=True)
                await asyncio.sleep(0.1)

    async def _db_batch_writer_loop(self):
        batch: List[EventPayload] = []
        last_flush_time = time.time()
        
        while self.running or not self.db_queue.empty():
            try:
                # Calculate timeout to ensure frequent flushes
                time_since_flush = time.time() - last_flush_time
                timeout = max(0.01, settings.BATCH_TIMEOUT_SECONDS - time_since_flush)
                
                try:
                    event = await asyncio.wait_for(self.db_queue.get(), timeout=timeout)
                    batch.append(event)
                    self.db_queue.task_done()
                except asyncio.TimeoutError:
                    # Timeout reached, proceed to flush batch if not empty
                    pass
                
                # Flush conditions
                if len(batch) >= settings.BATCH_SIZE or (batch and time.time() - last_flush_time >= settings.BATCH_TIMEOUT_SECONDS):
                    written = await db_manager.insert_events_batch(batch)
                    self.db_written_count += written
                    batch.clear()
                    last_flush_time = time.time()
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Error in DB batch writer: %s", e, exc_info=True)
                await asyncio.sleep(0.5)

    async def _flush_db_queue(self):
        """Flushes remaining elements in db_queue directly to DB."""
        batch: List[EventPayload] = []
        while not self.db_queue.empty():
            batch.append(self.db_queue.get_nowait())
            self.db_queue.task_done()
            if len(batch) >= settings.BATCH_SIZE:
                written = await db_manager.insert_events_batch(batch)
                self.db_written_count += written
                batch.clear()
                
        if batch:
            written = await db_manager.insert_events_batch(batch)
            self.db_written_count += written
            batch.clear()

# Singleton instance
pipeline = EventPipeline()
