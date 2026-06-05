from abc import ABC, abstractmethod
import logging
from typing import List, Dict, Any
from src.models.event import EventPayload, PurchaseEventModel, SystemEventModel

logger = logging.getLogger(__name__)

class AlertObserver(ABC):
    """
    Observer Pattern: Interface for alert subscribers.
    """
    @abstractmethod
    async def update(self, event: EventPayload, context: Dict[str, Any]) -> None:
        """Receive notification from publisher about processed event."""
        pass

class AlertPublisher:
    """
    Observer Pattern: Manages list of subscribers and notifies them on events.
    """
    def __init__(self):
        self._observers: List[AlertObserver] = []

    def attach(self, observer: AlertObserver):
        if observer not in self._observers:
            self._observers.append(observer)
            logger.info("Attached observer: %s", observer.__class__.__name__)

    def detach(self, observer: AlertObserver):
        if observer in self._observers:
            self._observers.remove(observer)
            logger.info("Detached observer: %s", observer.__class__.__name__)

    async def notify(self, event: EventPayload, context: Dict[str, Any]):
        for observer in self._observers:
            try:
                await observer.update(event, context)
            except Exception as e:
                logger.error("Error in observer %s: %s", observer.__class__.__name__, e, exc_info=True)

class SystemLogAlertObserver(AlertObserver):
    """Logs alerts when system events report critical status."""
    async def update(self, event: EventPayload, context: Dict[str, Any]) -> None:
        if isinstance(event, SystemEventModel) and event.status in ("warning", "critical"):
            logger.warning(
                "SYSTEM STATUS ALERT [%s]: Component '%s' reported '%s' value %f (Status: %s)",
                event.event_id,
                event.component,
                event.metric_name,
                event.metric_value,
                event.status
            )

class AnomalyAlertObserver(AlertObserver):
    """Flags purchases with unusually high amounts."""
    def __init__(self, amount_threshold: float = 1000.0):
        self.amount_threshold = amount_threshold

    async def update(self, event: EventPayload, context: Dict[str, Any]) -> None:
        if isinstance(event, PurchaseEventModel) and event.amount >= self.amount_threshold:
            logger.critical(
                "HIGH VALUE TRANSACTION DETECTED [%s]: User '%s' bought item '%s' for $%f (Quantity: %d)",
                event.event_id,
                event.user_id or "anonymous",
                event.item_id,
                event.amount,
                event.quantity
            )

class EmailAlertObserver(AlertObserver):
    """Simulates sending an e-mail for high severity warnings."""
    async def update(self, event: EventPayload, context: Dict[str, Any]) -> None:
        if isinstance(event, SystemEventModel) and event.status == "critical":
            logger.info(
                "[MOCK EMAIL] Sending alert notification: System component '%s' has critical status! Metric: %s=%f",
                event.component,
                event.metric_name,
                event.metric_value
            )

# Global publisher instance
alert_publisher = AlertPublisher()
