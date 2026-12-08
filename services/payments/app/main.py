from fastapi import FastAPI
from shopflow_common.health import install_health, install_metrics
from shopflow_common.telemetry import instrument_http

from app.db import session_factory
from app.routes import router

app = FastAPI(title="ShopFlow Payments")
instrument_http(app)
install_health(app, session_factory, broker_env="PAYMENTS_AMQP_URL")
install_metrics(app, session_factory, broker_env="PAYMENTS_AMQP_URL")
app.include_router(router)
