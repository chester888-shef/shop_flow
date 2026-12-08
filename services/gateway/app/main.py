import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from os import environ
from typing import Annotated, Literal

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials
from opentelemetry.trace import get_current_span
from shopflow_common.telemetry import instrument_http
from redis.asyncio import Redis
from redis.exceptions import RedisError
from shopflow_common.auth import Principal, bearer, require_scope

from app.rate_limit import Limits, client_limits, retry_after, user_limits
from app.upstreams import Upstreams, UpstreamUnavailable

Reader = Annotated[Principal, Depends(require_scope("orders:read", token_use="user"))]
Writer = Annotated[Principal, Depends(require_scope("orders:write", token_use="user"))]
Bearer = Annotated[HTTPAuthorizationCredentials, Depends(bearer)]
ResourceId = Annotated[int, Path(gt=0, le=2**31 - 1)]


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with (
        httpx.AsyncClient(trust_env=False) as client,
        Redis.from_url(environ["REDIS_URL"], socket_timeout=2, socket_connect_timeout=2) as redis,
    ):
        app.state.upstreams = Upstreams(client)
        app.state.redis = redis
        yield


app = FastAPI(title="ShopFlow Gateway", lifespan=lifespan)
instrument_http(app)


@app.get("/health/live")
async def live() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(request: Request) -> dict[str, str]:
    try:
        await request.app.state.redis.ping()
    except RedisError as exc:
        raise HTTPException(503, "Redis unavailable") from exc
    return {"status": "ready"}


@app.get("/health/details")
async def health_details(request: Request) -> dict[str, dict[str, str]]:
    upstreams: Upstreams = request.app.state.upstreams
    return {"circuits": {name: breaker.state for name, breaker in upstreams.breakers.items()}}


@app.post("/auth/{action}")
async def auth_proxy(
    action: Literal["register", "login", "refresh"], body: dict, request: Request,
) -> JSONResponse:
    # Anonymous endpoints are limited per client address against password guessing.
    await _enforce_limit(request, client_limits(_client_address(request), "auth"))
    upstreams: Upstreams = request.app.state.upstreams
    try:
        response = await upstreams.request("identity", "POST", f"/auth/{action}", json=body)
    except UpstreamUnavailable as exc:
        raise HTTPException(503, "Identity unavailable") from exc
    return _proxy_response(response)


@app.post("/orders", status_code=202)
async def create_order(
    body: dict,
    request: Request,
    principal: Writer,
    credentials: Bearer,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)],
) -> JSONResponse:
    await _enforce_limit(request, user_limits(principal.subject, create_order=True))
    upstreams: Upstreams = request.app.state.upstreams
    try:
        response = await upstreams.request(
            "orders", "POST", "/orders", json=body,
            headers={"Authorization": f"Bearer {credentials.credentials}", "Idempotency-Key": idempotency_key},
        )
    except UpstreamUnavailable as exc:
        raise HTTPException(503, "Orders unavailable") from exc
    return _proxy_response(response)


@app.get("/orders/{order_id}")
async def proxy_order(
    order_id: ResourceId, request: Request, principal: Reader, credentials: Bearer,
) -> JSONResponse:
    await _enforce_limit(request, user_limits(principal.subject, create_order=False))
    upstreams: Upstreams = request.app.state.upstreams
    try:
        response = await upstreams.request(
            "orders", "GET", f"/orders/{order_id}",
            headers={"Authorization": f"Bearer {credentials.credentials}"},
        )
    except UpstreamUnavailable as exc:
        raise HTTPException(503, "Orders unavailable") from exc
    return _proxy_response(response)


@app.get("/me/orders/{order_id}")
async def get_order(
    order_id: ResourceId, request: Request, principal: Reader, credentials: Bearer,
) -> JSONResponse:
    await _enforce_limit(request, user_limits(principal.subject, create_order=False))
    upstreams: Upstreams = request.app.state.upstreams
    try:
        order_response = await upstreams.request(
            "orders", "GET", f"/orders/{order_id}",
            headers={"Authorization": f"Bearer {credentials.credentials}"},
        )
    except UpstreamUnavailable as exc:
        raise HTTPException(503, "Orders unavailable") from exc
    if not order_response.is_success:
        return _proxy_response(order_response)

    try:
        service_token = await upstreams.service_token()
    except UpstreamUnavailable:
        return _aggregate(order_response, products=None, payments=None)

    headers = {"Authorization": f"Bearer {service_token}"}
    products, payments = await asyncio.gather(
        _load_optional(upstreams, "catalog", f"/catalog/orders/{order_id}/items", headers),
        _load_optional(upstreams, "payments", f"/payments/{order_id}", headers),
    )
    return _aggregate(order_response, products=products, payments=payments)


@app.get("/catalog/products")
async def list_products(
    request: Request,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    after_id: Annotated[int, Query(ge=0)] = 0,
) -> JSONResponse:
    await _enforce_limit(request, client_limits(_client_address(request), "catalog"))
    return await _proxy_catalog(request, f"/catalog/products?limit={limit}&after_id={after_id}")


@app.get("/catalog/products/{product_id}")
async def get_product(product_id: ResourceId, request: Request) -> JSONResponse:
    await _enforce_limit(request, client_limits(_client_address(request), "catalog"))
    return await _proxy_catalog(request, f"/catalog/products/{product_id}")


async def _proxy_catalog(request: Request, path: str) -> JSONResponse:
    upstreams: Upstreams = request.app.state.upstreams
    try:
        response = await upstreams.request("catalog", "GET", path)
    except UpstreamUnavailable as exc:
        raise HTTPException(503, "Catalog unavailable") from exc
    return _proxy_response(response)


def _client_address(request: Request) -> str:
    # The Gateway is the edge: X-Forwarded-For would let a client choose its own bucket.
    return request.client.host if request.client else "unknown"


async def _enforce_limit(request: Request, limits: Limits) -> None:
    try:
        wait_seconds = await retry_after(request.app.state.redis, limits)
    except RedisError as exc:
        raise HTTPException(503, "Rate limiter unavailable") from exc
    if wait_seconds:
        raise HTTPException(429, "Rate limit exceeded", headers={"Retry-After": str(wait_seconds)})


async def _load_optional(
    upstreams: Upstreams, service: str, path: str, headers: dict[str, str],
) -> list | None:
    try:
        response = await upstreams.request(service, "GET", path, headers=headers)
        if response.is_success:
            payload = response.json()
            if isinstance(payload, list):
                return payload
    except (UpstreamUnavailable, ValueError):
        pass
    return None


def _aggregate(order: httpx.Response, *, products: list | None, payments: list | None) -> JSONResponse:
    unavailable = [name for name, data in (("catalog", products), ("payments", payments)) if data is None]
    return JSONResponse({
        "order": _json_body(order), "products": products, "payment": payments,
        "partial": bool(unavailable), "unavailable": unavailable,
    })


def _json_body(response: httpx.Response):
    try:
        return response.json()
    except ValueError as exc:
        raise HTTPException(502, "Invalid upstream response") from exc


def _proxy_response(response: httpx.Response) -> JSONResponse:
    headers = {
        name: response.headers[name]
        for name in ("Cache-Control", "WWW-Authenticate")
        if name in response.headers
    }
    span_context = get_current_span().get_span_context()
    if span_context.is_valid:
        headers["X-Trace-Id"] = f"{span_context.trace_id:032x}"
    return JSONResponse(_json_body(response), status_code=response.status_code, headers=headers)
