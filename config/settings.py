import os
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    # App Settings
    APP_NAME: str = "HighPerformanceAnalytics"
    ENV: str = "production"
    DEBUG: bool = False
    HOST: str = "0.0.0.0"
    PORT: int = 8000
    
    # DB Settings
    DATABASE_URL: str = "sqlite+aiosqlite:///./analytics_events.db"
    DB_POOL_SIZE: int = 10
    DB_MAX_OVERFLOW: int = 20
    DB_TIMEOUT: int = 30
    
    # Cache Settings
    CACHE_CAPACITY: int = 1000  # LRU cache size limit
    CACHE_TTL_SECONDS: int = 60  # Time to live for cache entries
    
    # Ingestion Pipeline Settings
    QUEUE_MAX_SIZE: int = 50000
    PIPELINE_WORKERS: int = 8
    BATCH_SIZE: int = 100
    BATCH_TIMEOUT_SECONDS: float = 0.1
    
    # Thread Pool / Process Pool Settings
    MAX_THREAD_WORKERS: int = 16
    MAX_PROCESS_WORKERS: int = 4
    
    # Logging Settings
    LOG_LEVEL: str = "INFO"
    JSON_LOGS: bool = True

    model_config = SettingsConfigDict(
        env_prefix="APP_",
        case_sensitive=True,
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

# Singleton configuration instance
settings = Settings()
