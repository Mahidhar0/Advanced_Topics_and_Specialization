import logging
import json
from typing import List, Dict, Any
from sqlalchemy import Column, String, Float, Text, Index
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.orm import declarative_base
from sqlalchemy import text
from config.settings import settings
from src.models.event import EventPayload

logger = logging.getLogger(__name__)
Base = declarative_base()

class EventDBModel(Base):
    __tablename__ = "events"
    
    event_id = Column(String(36), primary_key=True, index=True)
    session_id = Column(String(50), nullable=False)
    user_id = Column(String(50), nullable=True)
    timestamp = Column(Float, nullable=False)
    event_type = Column(String(20), nullable=False)
    details = Column(Text, nullable=False)  # JSON serialized details

# Create explicit compound indexes for analytics queries
Index("ix_events_type_timestamp", EventDBModel.event_type, EventDBModel.timestamp)
Index("ix_events_session_timestamp", EventDBModel.session_id, EventDBModel.timestamp)

class DatabaseManager:
    _instance = None
    
    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super(DatabaseManager, cls).__new__(cls)
            cls._instance._initialized = False
        return cls._instance
        
    def __init__(self):
        if self._initialized:
            return
            
        # For aiosqlite, we want to specify connection pragmas to optimize write speed
        # WAL mode + synchronous NORMAL + temp_store MEMORY
        connect_args = {
            "timeout": settings.DB_TIMEOUT
        }
        
        self.engine = create_async_engine(
            settings.DATABASE_URL,
            pool_size=settings.DB_POOL_SIZE,
            max_overflow=settings.DB_MAX_OVERFLOW,
            connect_args=connect_args
        )
        
        self.session_factory = async_sessionmaker(
            bind=self.engine,
            class_=AsyncSession,
            expire_on_commit=False
        )
        self._initialized = True
        
    async def initialize(self):
        """Configure performance options and create schemas."""
        # SQLite tuning pragmas
        async with self.engine.connect() as conn:
            await conn.execute(text("PRAGMA journal_mode=WAL;"))
            await conn.execute(text("PRAGMA synchronous=NORMAL;"))
            await conn.execute(text("PRAGMA cache_size=-64000;"))  # 64MB Cache
            await conn.execute(text("PRAGMA temp_store=MEMORY;"))
            await conn.execute(text("PRAGMA mmap_size=30000000000;"))  # Memory map file
            await conn.commit()
            
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            
        logger.info("Database initialized successfully with performance PRAGMAs and tables.")
        
    async def insert_events_batch(self, events: List[EventPayload]) -> int:
        """
        Inserts a batch of events inside a single transaction.
        Batch inserting is crucial for SQLite transaction speed.
        """
        if not events:
            return 0
            
        async with self.session_factory() as session:
            async with session.begin():
                db_models = []
                for event in events:
                    # Filter out base fields to store in details JSON
                    base_fields = {"event_id", "session_id", "user_id", "timestamp", "event_type"}
                    event_dict = event.model_dump()
                    details_dict = {k: v for k, v in event_dict.items() if k not in base_fields}
                    
                    db_model = EventDBModel(
                        event_id=event.event_id,
                        session_id=event.session_id,
                        user_id=event.user_id,
                        timestamp=event.timestamp,
                        event_type=event.event_type,
                        details=json.dumps(details_dict)
                    )
                    db_models.append(db_model)
                session.add_all(db_models)
            await session.commit()
        return len(events)

    async def get_analytics_summary(self) -> Dict[str, Any]:
        """
        Execute raw aggregates to serve dashboards/analytics.
        Uses optimized SQL query execution.
        """
        async with self.engine.connect() as conn:
            # Query event counts by type
            type_counts_res = await conn.execute(
                text("SELECT event_type, COUNT(*) as cnt FROM events GROUP BY event_type")
            )
            type_counts = {row[0]: row[1] for row in type_counts_res.fetchall()}
            
            # Query total events
            total_events = sum(type_counts.values())
            
            # Query specific metrics for purchase
            purchase_metrics_res = await conn.execute(
                text("""
                    SELECT 
                        COUNT(*) as count, 
                        SUM(CAST(json_extract(details, '$.amount') AS REAL)) as total_rev,
                        AVG(CAST(json_extract(details, '$.amount') AS REAL)) as avg_val
                    FROM events 
                    WHERE event_type = 'purchase'
                """)
            )
            purchase_metrics = purchase_metrics_res.fetchone()
            
            # Query warning/critical count
            system_alerts_res = await conn.execute(
                text("""
                    SELECT COUNT(*) 
                    FROM events 
                    WHERE event_type = 'system' 
                      AND json_extract(details, '$.status') IN ('warning', 'critical')
                """)
            )
            system_alerts = system_alerts_res.scalar() or 0

            return {
                "total_events": total_events,
                "breakdown": type_counts,
                "purchases": {
                    "count": purchase_metrics[0] if purchase_metrics else 0,
                    "total_revenue": round(purchase_metrics[1] or 0.0, 2) if purchase_metrics else 0.0,
                    "average_value": round(purchase_metrics[2] or 0.0, 2) if purchase_metrics else 0.0
                },
                "system_alerts_count": system_alerts
            }
            
    async def cleanup(self):
        """Dispose of the engine connection pool."""
        await self.engine.dispose()
        logger.info("Database connection engine cleaned up.")

# Singleton instance
db_manager = DatabaseManager()
