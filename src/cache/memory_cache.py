import asyncio
import time
import functools
from collections import OrderedDict
from typing import Any, Optional, Dict, Tuple, Callable
from src.cache.base import BaseCache
from config.settings import settings

class MemoryCache(BaseCache):
    _instance = None
    _lock = asyncio.Lock()
    
    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super(MemoryCache, cls).__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self, capacity: int = None, default_ttl: int = None):
        if self._initialized:
            return
        self.capacity = capacity or settings.CACHE_CAPACITY
        self.default_ttl = default_ttl or settings.CACHE_TTL_SECONDS
        
        # OrderedDict maintains key order. Evict from front (least recently used), add/refresh to back.
        # Structure: {key: (value, expire_time)}
        self.cache: OrderedDict[str, Tuple[Any, float]] = OrderedDict()
        
        # Performance metrics
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        
        self._initialized = True

    async def get(self, key: str) -> Optional[Any]:
        async with self._lock:
            if key not in self.cache:
                self.misses += 1
                return None
                
            val, expire_time = self.cache[key]
            
            # Check expiration
            if expire_time and time.time() > expire_time:
                del self.cache[key]
                self.misses += 1
                return None
                
            # Move key to end to mark it as recently used
            self.cache.move_to_end(key)
            self.hits += 1
            return val

    async def set(self, key: str, value: Any, ttl: Optional[int] = None) -> None:
        async with self._lock:
            # Refresh position if key already exists
            if key in self.cache:
                del self.cache[key]
                
            # Evict if capacity reached
            if len(self.cache) >= self.capacity:
                # popitem(last=False) pops the first item (LRU)
                self.cache.popitem(last=False)
                self.evictions += 1
                
            # Set expiration time
            actual_ttl = ttl if ttl is not None else self.default_ttl
            expire_time = time.time() + actual_ttl if actual_ttl > 0 else 0
            
            self.cache[key] = (value, expire_time)

    async def delete(self, key: str) -> None:
        async with self._lock:
            if key in self.cache:
                del self.cache[key]

    async def clear(self) -> None:
        async with self._lock:
            self.cache.clear()
            self.hits = 0
            self.misses = 0
            self.evictions = 0

    def get_stats(self) -> Dict[str, Any]:
        total_requests = self.hits + self.misses
        hit_ratio = (self.hits / total_requests * 100) if total_requests > 0 else 0.0
        return {
            "size": len(self.cache),
            "capacity": self.capacity,
            "hits": self.hits,
            "misses": self.misses,
            "evictions": self.evictions,
            "hit_ratio_percent": round(hit_ratio, 2)
        }

# Singleton instance
memory_cache = MemoryCache()

# Cache decorator for async functions
def cached(ttl: Optional[int] = None, key_builder: Optional[Callable[..., str]] = None):
    """
    Decorator to cache the results of an async function.
    """
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            # Create a cache key from arguments
            if key_builder:
                key = key_builder(*args, **kwargs)
            else:
                # Basic key generation: funcname + args + kwargs
                args_str = ":".join(map(str, args))
                kwargs_str = ":".join(f"{k}={v}" for k, v in sorted(kwargs.items()))
                key = f"{func.__module__}:{func.__name__}:{args_str}:{kwargs_str}"
                
            cached_value = await memory_cache.get(key)
            if cached_value is not None:
                return cached_value
                
            # Run the actual function and cache results
            result = await func(*args, **kwargs)
            await memory_cache.set(key, result, ttl=ttl)
            return result
        return wrapper
    return decorator
