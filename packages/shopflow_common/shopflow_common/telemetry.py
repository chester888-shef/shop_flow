import atexit
import json
import logging
import signal
import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from functools import lru_cache
from os import environ
from typing import TYPE_CHECKING

from opentelemetry import context, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Span, SpanKind
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

if TYPE_CHECKING:
    from fastapi import FastAPI

propagator = TraceContextTextMapPropagator()
tracer = trace.get_tracer("shopflow")


class TraceLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        span_context = trace.get_current_span().get_span_context()
        entry = {
            "timestamp": self.formatTime(record), "level": record.levelname,
            "service": environ.get("OTEL_SERVICE_NAME", "shopflow"),
            "logger": record.name, "message": record.getMessage(),
            "trace_id": f"{span_context.trace_id:032x}" if span_context.is_valid else None,
            "span_id": f"{span_context.span_id:016x}" if span_context.is_valid else None,
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False)


@lru_cache
def configure_tracing() -> bool:
    endpoint = environ.get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
    if not endpoint:
        return False

    provider = TracerProvider(resource=Resource.create({
        "service.name": environ.get("OTEL_SERVICE_NAME", "shopflow"),
    }))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, timeout=3)))
    trace.set_tracer_provider(provider)
    # Spans are exported in batches: flush the last ones when the process stops,
    # otherwise every restart or deploy cuts the end off the traces in progress.
    atexit.register(provider.shutdown)
    _exit_cleanly_on_sigterm()

    handler = logging.StreamHandler()
    handler.setFormatter(TraceLogFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logger = logging.getLogger(name)
        logger.handlers.clear()
        logger.propagate = True
    return True


def _exit_cleanly_on_sigterm() -> None:
    """Turn SIGTERM (docker stop) into a normal exit, so that atexit handlers run.

    Uvicorn replaces this handler with its own graceful shutdown, which also exits normally.
    """
    if threading.current_thread() is not threading.main_thread():
        return
    if signal.getsignal(signal.SIGTERM) in (signal.SIG_DFL, None):
        signal.signal(signal.SIGTERM, _raise_system_exit)


def _raise_system_exit(_signum, _frame) -> None:
    raise SystemExit(0)


def instrument_http(app: "FastAPI") -> None:
    if not configure_tracing():
        return

    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

    FastAPIInstrumentor.instrument_app(
        app, excluded_urls="/openapi.json,/health/", exclude_spans=["receive", "send"],
    )
    HTTPXClientInstrumentor().instrument()


def current_trace_headers() -> dict[str, str] | None:
    headers: dict[str, str] = {}
    propagator.inject(headers)
    return headers or None


def _extract(headers: Mapping[str, object] | None) -> context.Context:
    carrier: dict[str, str] = {}
    if headers:
        for key in ("traceparent", "tracestate"):
            value = headers.get(key)
            if isinstance(value, bytes):
                value = value.decode("ascii", errors="replace")
            if isinstance(value, str):
                carrier[key] = value
    return propagator.extract(carrier, context.Context())


@contextmanager
def message_span(
    name: str,
    headers: Mapping[str, object] | None,
    *,
    kind: SpanKind,
    attributes: dict[str, str | int] | None = None,
) -> Iterator[Span]:
    with tracer.start_as_current_span(
        name, context=_extract(headers), kind=kind, attributes=attributes,
        record_exception=False,
    ) as span:
        yield span


@contextmanager
def message_log_context(headers: Mapping[str, object] | None) -> Iterator[None]:
    token = context.attach(_extract(headers))
    try:
        yield
    finally:
        context.detach(token)
