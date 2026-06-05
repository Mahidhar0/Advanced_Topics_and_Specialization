import asyncio
import pytest
import time
from src.cache.memory_cache import MemoryCache, cached

@pytest.fixture
def clean_cache():
    # Construct a local test instance instead of singleton to avoid contamination
    cache = MemoryCache()
    # Manually configure capacity to override the settings configuration for isolation
    cache.capacity = 3
    cache.default_ttl = 1
    # Clear the internal dict
    cache.cache.clear()
    cache.hits = 0
    cache.misses = 0
    cache.evictions = 0
    return cache

@pytest.mark.asyncio
async def test_cache_set_get(clean_cache):
    cache = clean_cache
    await cache.set("k1", "v1")
    val = await cache.get("k1")
    assert val == "v1"
    
    # Missing key
    assert await cache.get("k2") is None

@pytest.mark.asyncio
async def test_cache_lru_eviction(clean_cache):
    cache = clean_cache
    # Max capacity is 3
    await cache.set("k1", "v1")
    await cache.set("k2", "v2")
    await cache.set("k3", "v3")
    
    # Access k1 to make it recently used
    await cache.get("k1")
    
    # Add k4 -> should evict k2 (k1 is recently used, k3 is newer than k2)
    await cache.set("k4", "v4")
    
    assert await cache.get("k2") is None  # Evicted
    assert await cache.get("k1") == "v1"
    assert await cache.get("k3") == "v3"
    assert await cache.get("k4") == "v4"
    assert cache.evictions == 1

@pytest.mark.asyncio
async def test_cache_ttl_expiry(clean_cache):
    cache = clean_cache
    # Set with low TTL of 0.1 second
    await cache.set("k1", "v1", ttl=0.1)
    
    val_before = await cache.get("k1")
    assert val_before == "v1"
    
    # Wait for TTL to expire
    await asyncio.sleep(0.15)
    
    val_after = await cache.get("k1")
    assert val_after is None

@pytest.mark.asyncio
async def test_cached_decorator():
    # Use global singleton or mock for decorator test
    # Ensure it's clear
    from src.cache.memory_cache import memory_cache
    await memory_cache.clear()
    
    call_count = 0
    
    @cached(ttl=2)
    async def slow_add(a: int, b: int):
        nonlocal call_count
        call_count += 1
        return a + b

    # First call - executes function
    res1 = await slow_add(2, 3)
    assert res1 == 5
    assert call_count == 1
    
    # Second call - retrieves from cache
    res2 = await slow_add(2, 3)
    assert res2 == 5
    assert call_count == 1  # call count hasn't changed
    
    # Different arguments - executes function
    res3 = await slow_add(4, 5)
    assert res3 == 9
    assert call_count == 2
