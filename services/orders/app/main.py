from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from shopflow_common.health import install_health, install_metrics
from shopflow_common.telemetry import instrument_http

from app.db import session_factory
from app.metrics import saga_metrics
from app.routes import router
from app.services import IdempotencyConflict

app = FastAPI(title="ShopFlow Orders")
instrument_http(app)
install_health(app, session_factory, broker_env="ORDERS_AMQP_URL")
install_metrics(app, session_factory, broker_env="ORDERS_AMQP_URL", saga_metrics=saga_metrics)
app.include_router(router)


@app.exception_handler(IdempotencyConflict)
async def handle_idempotency_conflict(
    _request: Request, _exception: IdempotencyConflict
) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={"detail": "Idempotency-Key was used for a different request"},
    )
