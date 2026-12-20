"""FastAPI application factory.

Run:  uvicorn interfaces.api.app:create_app --factory --app-dir src
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, FastAPI, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError

from infrastructure.config import Settings
from interfaces.api.schemas import AcceptedResponse, PaymentWebhook
from interfaces.api.signature import SIGNATURE_HEADER, verify_signature

logger = logging.getLogger("payment_events.api")


def build_router(settings: Settings) -> APIRouter:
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

        # 4) Day 1: log only. Later this becomes "publish to Kafka", then return.
        logger.info(
            "webhook accepted event_id=%s type=%s order_ref=%s amount=%s",
            event.event_id,
            event.type,
            event.order_ref,
            event.amount,
        )
        return AcceptedResponse(event_id=event.event_id)

    return router


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    logging.basicConfig(
        level=settings.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )

    app = FastAPI(title="Payment Events API", version="0.1.0")
    app.include_router(build_router(settings))
    return app
