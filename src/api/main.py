import time
import logging
from fastapi import FastAPI, Request
from fastapi.responses import RedirectResponse
from fastapi.middleware.cors import CORSMiddleware
from config.settings import settings
from src.utils.logging import setup_logging
from src.utils.executor import executor_manager
from src.database.db import db_manager
from src.services.pipeline import pipeline
from src.services.observer import (
    alert_publisher,
    SystemLogAlertObserver,
    AnomalyAlertObserver,
    EmailAlertObserver
)
from src.api.router import router

logger = logging.getLogger(__name__)

# Setup logging immediately before any app initialization
setup_logging()

app = FastAPI(
    title=settings.APP_NAME,
    description="High-Performance Analytics Event Ingestion Engine",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# Enable CORS for frontend flexibility
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.middleware("http")
async def log_request_middleware(request: Request, call_next):
    """
    HTTP middleware that measures request execution time and captures
    unhandled exceptions for metrics logging.
    """
    start_time = time.perf_counter()
    response = None
    try:
        response = await call_next(request)
        return response
    except Exception as e:
        logger.error(
            "Unhandled exception in request %s %s: %s",
            request.method,
            request.url.path,
            e,
            exc_info=True
        )
        raise
    finally:
        process_time = time.perf_counter() - start_time
        # Only log requests that are NOT dashboard and metrics polling to avoid log cluttering
        if not request.url.path.endswith(("/metrics", "/dashboard", "/favicon.ico")):
            logger.info(
                "%s %s completed in %.2fms | Status: %s",
                request.method,
                request.url.path,
                process_time * 1000,
                response.status_code if response else "500"
            )

@app.on_event("startup")
async def startup_event():
    logger.info("Starting up %s...", settings.APP_NAME)
    
    # Initialize DB (creates WAL mode and tables/indexes)
    await db_manager.initialize()
    
    # Set up alert observers
    alert_publisher.attach(SystemLogAlertObserver())
    alert_publisher.attach(AnomalyAlertObserver())
    alert_publisher.attach(EmailAlertObserver())
    
    # Start pipeline (queues + async worker tasks)
    await pipeline.start()
    
    logger.info("%s startup completed.", settings.APP_NAME)

@app.on_event("shutdown")
async def shutdown_event():
    logger.info("Shutting down %s...", settings.APP_NAME)
    
    # Shut down background queue workers and flush queues to database
    await pipeline.stop()
    
    # Close database pool connections
    await db_manager.cleanup()
    
    # Shut down thread and process pool executors
    executor_manager.shutdown()
    
    logger.info("Shutdown sequence completed.")

# Include endpoints router
app.include_router(router, prefix="/api/v1")

@app.get("/")
async def root_redirect():
    """Redirect to dashboard by default."""
    return RedirectResponse(url="/api/v1/dashboard")
