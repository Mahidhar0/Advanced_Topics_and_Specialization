from typing import Dict, Any
from src.models.event import (
    EventPayload,
    ClickEventModel,
    PurchaseEventModel,
    SystemEventModel,
    parse_event
)

class EventFactory:
    """
    Factory Pattern: Creates and validates event instances based on payload types.
    """
    
    @staticmethod
    def create_event(data: Dict[str, Any]) -> EventPayload:
        """
        Create a validated Event object from raw payload dictionary.
        Raises ValueError if event type is invalid or Pydantic validation fails.
        """
        try:
            return parse_event(data)
        except Exception as e:
            # Wrap standard validation errors into descriptive ValueError
            raise ValueError(f"Failed to create event: {str(e)}") from e
