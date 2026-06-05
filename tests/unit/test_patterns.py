import pytest
import asyncio
from typing import Dict, Any
from src.services.factory import EventFactory
from src.models.event import ClickEventModel, PurchaseEventModel, SystemEventModel
from src.services.strategy import FastProcessingStrategy, ThoroughProcessingStrategy
from src.services.observer import AlertPublisher, AlertObserver, alert_publisher

# Mock Observer for testing
class MockObserver(AlertObserver):
    def __init__(self):
        self.received_events = []
        
    async def update(self, event: Any, context: Dict[str, Any]) -> None:
        self.received_events.append((event, context))

def test_event_factory_valid_events():
    # Click Event
    click_data = {
        "event_type": "click",
        "session_id": "session123",
        "target_url": "http://example.com",
        "element_id": "submit-btn",
        "page_load_time_ms": 142.5
    }
    event = EventFactory.create_event(click_data)
    assert isinstance(event, ClickEventModel)
    assert event.element_id == "submit-btn"
    assert event.timestamp > 0
    
    # Purchase Event
    purchase_data = {
        "event_type": "purchase",
        "session_id": "session456",
        "item_id": "item-99",
        "amount": 299.99,
        "quantity": 2,
        "currency": "USD"
    }
    event = EventFactory.create_event(purchase_data)
    assert isinstance(event, PurchaseEventModel)
    assert event.amount == 299.99
    
    # System Event
    system_data = {
        "event_type": "system",
        "session_id": "session789",
        "component": "auth-service",
        "metric_name": "cpu_load",
        "metric_value": 85.3,
        "status": "warning"
    }
    event = EventFactory.create_event(system_data)
    assert isinstance(event, SystemEventModel)
    assert event.status == "warning"

def test_event_factory_invalid_events():
    # Invalid event type
    with pytest.raises(ValueError) as exc:
        EventFactory.create_event({"event_type": "invalid_type", "session_id": "12345"})
    assert "Unknown event type" in str(exc.value)

    # Missing field
    with pytest.raises(ValueError) as exc:
        EventFactory.create_event({"event_type": "click", "session_id": "12345"})
    assert "Failed to create event" in str(exc.value)

@pytest.mark.asyncio
async def test_processing_strategies():
    event = EventFactory.create_event({
        "event_type": "click",
        "session_id": "session_str",
        "target_url": "http://google.com",
        "element_id": "search-input",
        "page_load_time_ms": 12.0
    })
    
    fast_strat = FastProcessingStrategy()
    fast_res = await fast_strat.process(event)
    assert fast_res["strategy"] == "fast"
    assert fast_res["status"] == "processed"
    
    thorough_strat = ThoroughProcessingStrategy()
    thorough_res = await thorough_strat.process(event)
    assert thorough_res["strategy"] == "thorough"
    assert thorough_res["status"] == "enriched"
    assert "computational_score" in thorough_res["enrichment"]

@pytest.mark.asyncio
async def test_observer_pattern():
    publisher = AlertPublisher()
    obs1 = MockObserver()
    obs2 = MockObserver()
    
    publisher.attach(obs1)
    publisher.attach(obs2)
    
    event = EventFactory.create_event({
        "event_type": "system",
        "session_id": "session_obs",
        "component": "db-pool",
        "metric_name": "active_connections",
        "metric_value": 90.0,
        "status": "critical"
    })
    
    context = {"strategy": "fast", "processed": True}
    await publisher.notify(event, context)
    
    assert len(obs1.received_events) == 1
    assert len(obs2.received_events) == 1
    assert obs1.received_events[0][0].event_id == event.event_id
    assert obs1.received_events[0][1] == context
    
    # Detach obs1
    publisher.detach(obs1)
    await publisher.notify(event, context)
    
    assert len(obs1.received_events) == 1  # Not incremented
    assert len(obs2.received_events) == 2  # Incremented
