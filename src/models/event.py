from typing import Literal, Optional, Dict, Any, Union
from pydantic import BaseModel, Field, field_validator
import uuid
import time

class BaseEventModel(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    session_id: str = Field(..., min_length=5)
    user_id: Optional[str] = None
    timestamp: float = Field(default_factory=time.time)
    event_type: str

class ClickEventModel(BaseEventModel):
    event_type: Literal["click"] = "click"
    target_url: str
    element_id: str
    page_load_time_ms: float = Field(..., ge=0)

class PurchaseEventModel(BaseEventModel):
    event_type: Literal["purchase"] = "purchase"
    item_id: str
    amount: float = Field(..., gt=0)
    quantity: int = Field(..., gt=0)
    currency: str = Field(default="USD", min_length=3, max_length=3)

class SystemEventModel(BaseEventModel):
    event_type: Literal["system"] = "system"
    component: str
    metric_name: str
    metric_value: float
    status: Literal["info", "warning", "critical"] = "info"

# Union type for event ingestion
EventPayload = Union[ClickEventModel, PurchaseEventModel, SystemEventModel]

def parse_event(data: Dict[str, Any]) -> EventPayload:
    """
    Parse a raw dictionary payload into the correct Event model.
    """
    event_type = data.get("event_type")
    if not event_type:
        raise ValueError("Missing 'event_type' field in payload.")
        
    if event_type == "click":
        return ClickEventModel(**data)
    elif event_type == "purchase":
        return PurchaseEventModel(**data)
    elif event_type == "system":
        return SystemEventModel(**data)
    else:
        raise ValueError(f"Unknown event type: {event_type}")
