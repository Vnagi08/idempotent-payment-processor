"""FastAPI application factory.

Run:  uvicorn interfaces.api.app:create_app --factory --app-dir src
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import APIRouter, FastAPI, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError

from application.ports import EventPublishError, EventQueue
from application.use_cases.ingest_webhook import IngestWebhook
from infrastructure.config import ApiSettings
from infrastructure.messaging.kafka_queue import KafkaQueue
from interfaces.api.schemas import AcceptedResponse, PaymentWebhook
from interfaces.api.signature import SIGNATURE_HEADER, verify_signature

logger = logging.getLogger("payment_events.api")

RETRY_AFTER_SECONDS = "5"


def build_router(settings: ApiSettings, ingest: IngestWebhook) -> APIRouter:
    router = APIRouter()
    secret = settings.webhook_secret.get_secret_value().encode()

    @router.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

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
            logger.warning("webhook rejected: invalid signature")
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, detail="invalid signature")

        # 3) Validate the payload shape.
        try:
            webhook = PaymentWebhook.model_validate_json(body)
        except ValidationError as exc:
            # Re-raise as FastAPI's own error type -> standard 422 response body.
            raise RequestValidationError(exc.errors(include_url=False)) from exc

        event = webhook.to_domain()

        # 4) Durably enqueue. Only after the queue accepts it do we promise 202.
        try:
            await ingest.execute(event)
        except EventPublishError:
            logger.exception("webhook not accepted: queue unavailable event_id=%s", event.event_id)
            # 503 + Retry-After: "not your fault, try again later" -> provider retries.
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="event queue unavailable, retry later",
                headers={"Retry-After": RETRY_AFTER_SECONDS},
            ) from None

        return AcceptedResponse(event_id=event.event_id)

    return router


def create_app(settings: ApiSettings | None = None, queue: EventQueue | None = None) -> FastAPI:
    """Build the API.

    With no `queue`, a KafkaQueue is created and started/stopped with the app.
    Tests pass their own queue (e.g. an in-memory fake) and no Kafka is needed.
    """
    settings = settings or ApiSettings()
    logging.basicConfig(
        level=settings.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )

    kafka_queue: KafkaQueue | None = None
    if queue is None:
        kafka_queue = KafkaQueue(settings.kafka)
        queue = kafka_queue

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if kafka_queue is not None:
            await kafka_queue.start()
        try:
            yield
        finally:
            if kafka_queue is not None:
                await kafka_queue.stop()

    app = FastAPI(title="Payment Events API", version="0.2.0", lifespan=lifespan)
    app.include_router(build_router(settings, IngestWebhook(queue)))
    return app
