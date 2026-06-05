from abc import ABC, abstractmethod
from typing import Any, Optional, Dict

class BaseCache(ABC):
    @abstractmethod
    async def get(self, key: str) -> Optional[Any]:
        """Retrieve an item from the cache."""
        pass

    @abstractmethod
    async def set(self, key: str, value: Any, ttl: Optional[int] = None) -> None:
        """Store an item in the cache with an optional Time-To-Live (TTL)."""
        pass

    @abstractmethod
    async def delete(self, key: str) -> None:
        """Remove an item from the cache."""
        pass

    @abstractmethod
    async def clear(self) -> None:
        """Clear all items from the cache."""
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Retrieve cache hit, miss, and size statistics."""
        pass
