import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor
from typing import Callable, TypeVar, Any
from config.settings import settings

T = TypeVar("T")
logger = logging.getLogger(__name__)

class ExecutorManager:
    _instance = None
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(ExecutorManager, cls).__new__(cls)
            cls._instance._initialized = False
        return cls._instance
        
    def __init__(self):
        if self._initialized:
            return
        self.thread_executor = ThreadPoolExecutor(
            max_workers=settings.MAX_THREAD_WORKERS,
            thread_name_prefix="async-thread-pool"
        )
        self.process_executor = ProcessPoolExecutor(
            max_workers=settings.MAX_PROCESS_WORKERS
        )
        self.is_shutdown = False
        self._initialized = True
        logger.info(
            "ExecutorManager initialized with ThreadPool(%d) and ProcessPool(%d)",
            settings.MAX_THREAD_WORKERS,
            settings.MAX_PROCESS_WORKERS
        )
        
    def _check_and_restart(self):
        if getattr(self, "is_shutdown", False):
            self.thread_executor = ThreadPoolExecutor(
                max_workers=settings.MAX_THREAD_WORKERS,
                thread_name_prefix="async-thread-pool"
            )
            self.process_executor = ProcessPoolExecutor(
                max_workers=settings.MAX_PROCESS_WORKERS
            )
            self.is_shutdown = False
            logger.info("ExecutorManager restarted pools after shutdown.")

    async def run_in_thread(self, func: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        """Run a synchronous, I/O bound function in the thread pool."""
        self._check_and_restart()
        loop = asyncio.get_running_loop()
        # ThreadPoolExecutor doesn't support keyword arguments directly in submit
        if kwargs:
            fn = lambda: func(*args, **kwargs)
            return await loop.run_in_executor(self.thread_executor, fn)
        return await loop.run_in_executor(self.thread_executor, func, *args)
        
    async def run_in_process(self, func: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        """Run a synchronous, CPU-bound function in the process pool."""
        self._check_and_restart()
        loop = asyncio.get_running_loop()
        if kwargs:
            fn = lambda: func(*args, **kwargs)
            return await loop.run_in_executor(self.process_executor, fn)
        return await loop.run_in_executor(self.process_executor, func, *args)
        
    def shutdown(self):
        """Shut down pools and wait for active tasks to complete."""
        logger.info("Shutting down executors...")
        self.thread_executor.shutdown(wait=True)
        self.process_executor.shutdown(wait=True)
        self.is_shutdown = True
        logger.info("Executors shut down successfully.")

# Singleton instance
executor_manager = ExecutorManager()
