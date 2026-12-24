"""FastAPI application factory.

Run:  uvicorn interfaces.api.app:serve --factory --no-access-log --app-dir src
(`serve` = settings from env + JSON logging; our middleware writes the access line.)
"""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict

from fastapi import APIRouter, FastAPI, HTTPException, Request, Response, status
from fastapi.exceptions import RequestValidationError
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, CollectorRegistry, generate_latest
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncEngine

from application.observability import Metrics, annotate, log_context
from application.ports import EventPublishError, EventQueue, StatsUnavailableError
from application.use_cases.get_stats import GetStats
from application.use_cases.ingest_webhook import IngestWebhook
from infrastructure.config import ApiSettings
from infrastructure.db.session import create_engine, create_session_factory
from infrastructure.db.stats import SqlTableCounts
from infrastructure.logging_config import configure_logging
from infrastructure.messaging.kafka_dlq_count import KafkaDeadLetterCount
from infrastructure.messaging.kafka_queue import KafkaQueue
from infrastructure.metrics import metrics_for
from interfaces.api.schemas import AcceptedResponse, PaymentWebhook, StatsResponse
from interfaces.api.signature import SIGNATURE_HEADER, verify_signature

logger = logging.getLogger("payment_events.api")

RETRY_AFTER_SECONDS = "5"
REQUEST_ID_HEADER = "X-Request-ID"


def build_router(
    settings: ApiSettings,
    ingest: IngestWebhook,
    metrics: Metrics,
    registry: CollectorRegistry,
    stats: GetStats | None = None,
) -> APIRouter:
    router = APIRouter()
    secret = settings.webhook_secret.get_secret_value().encode()

    @router.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @router.get("/metrics", include_in_schema=False)
    async def prometheus_metrics() -> Response:
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @router.get("/stats", response_model=StatsResponse)
    async def system_stats() -> StatsResponse:
        """Durable counts: rows in Postgres and messages in the DLQ topic."""
        if stats is None:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, detail="stats not configured")
        try:
            result = await stats.execute()
        except StatsUnavailableError as exc:
            annotate(error=repr(exc))
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="stats unavailable, retry later",
                headers={"Retry-After": RETRY_AFTER_SECONDS},
            ) from None
        return StatsResponse(**asdict(result))

    @router.post(
        "/webhooks/payments",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=AcceptedResponse,
    )
    async def receive_payment_webhook(request: Request) -> AcceptedResponse:
        # 1) Raw bytes FIRST: the signature covers the exact bytes sent.
        body = await request.body()

        # 2) Authenticate before parsing — never spend effort on unauthenticated input.
        if not verify_signature(secret, body, request.headers.get(SIGNATURE_HEADER)):
            metrics.event_received("invalid_signature")
            annotate(outcome="invalid_signature")
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, detail="invalid signature")

        # 3) Validate the payload shape.
        try:
            webhook = PaymentWebhook.model_validate_json(body)
        except ValidationError as exc:
            metrics.event_received("invalid_payload")
            annotate(outcome="invalid_payload", errors=exc.error_count())
            # Re-raise as FastAPI's own error type -> standard 422 response body.
            raise RequestValidationError(exc.errors(include_url=False)) from exc

        event = webhook.to_domain()
        annotate(event_id=event.event_id)

        # 4) Durably enqueue. Only after the queue accepts it do we promise 202.
        try:
            await ingest.execute(event)
        except EventPublishError as exc:
            metrics.event_received("queue_unavailable")
            annotate(outcome="queue_unavailable", error=repr(exc))
            # 503 + Retry-After: "not your fault, try again later" -> provider retries.
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="event queue unavailable, retry later",
                headers={"Retry-After": RETRY_AFTER_SECONDS},
            ) from None

        metrics.event_received("accepted")
        annotate(outcome="accepted")
        return AcceptedResponse(event_id=event.event_id)

    return router


# Polled constantly by healthchecks and Prometheus: log them at DEBUG only.
_QUIET_PATHS = frozenset({"/health", "/metrics"})


async def request_context(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """One correlation id and ONE log line per request (method, path, status, duration).

    The id comes from the caller's X-Request-ID header if present (so a provider's
    or gateway's id flows through), else a new one; it is echoed in the response.
    """
    request_id = request.headers.get(REQUEST_ID_HEADER) or uuid.uuid4().hex
    with log_context(request_id=request_id, method=request.method, path=request.url.path):
        started = time.perf_counter()
        response = await call_next(request)
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        response.headers[REQUEST_ID_HEADER] = request_id
        if request.url.path in _QUIET_PATHS:
            level = logging.DEBUG
        elif response.status_code >= 500:
            level = logging.ERROR
        elif response.status_code >= 400:
            level = logging.WARNING
        else:
            level = logging.INFO
        logger.log(
            level,
            "request handled",
            extra={"status": response.status_code, "duration_ms": duration_ms},
        )
        return response


def create_app(
    settings: ApiSettings | None = None,
    queue: EventQueue | None = None,
    registry: CollectorRegistry | None = None,
    stats: GetStats | None = None,
) -> FastAPI:
    """Build the API.

    With no `queue`, a KafkaQueue is created and started/stopped with the app, and
    so are the /stats adapters (Postgres counts, DLQ offsets) unless `stats` is given.
    Tests pass their own queue (e.g. an in-memory fake) and no Kafka is needed; they
    pass `stats` too if they call /stats (otherwise it answers 503).
    Metrics go to `registry` (default: the process-wide one that /metrics serves);
    tests pass a fresh CollectorRegistry so app instances don't share counters.
    """
    settings = settings or ApiSettings()
    registry = registry if registry is not None else REGISTRY
    metrics = metrics_for(registry)

    kafka_queue: KafkaQueue | None = None
    dlq_count: KafkaDeadLetterCount | None = None
    engine: AsyncEngine | None = None
    if queue is None:
        kafka_queue = KafkaQueue(settings.kafka)
        queue = kafka_queue
        if stats is None:
            engine = create_engine(settings.database)
            dlq_count = KafkaDeadLetterCount(settings.kafka)
            stats = GetStats(SqlTableCounts(create_session_factory(engine)), dlq_count)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if kafka_queue is not None:
            await kafka_queue.start()
        if dlq_count is not None:
            await dlq_count.start()
        try:
            yield
        finally:
            if dlq_count is not None:
                await dlq_count.stop()
            if kafka_queue is not None:
                await kafka_queue.stop()
            if engine is not None:
                await engine.dispose()

    app = FastAPI(title="Payment Events API", version="0.2.0", lifespan=lifespan)
    app.middleware("http")(request_context)
    app.include_router(build_router(settings, IngestWebhook(queue), metrics, registry, stats))
    return app


def serve() -> FastAPI:
    """Production entrypoint for uvicorn: settings from the environment, JSON logs."""
    settings = ApiSettings()
    configure_logging(settings.log_level, settings.log_format)
    return create_app(settings)
