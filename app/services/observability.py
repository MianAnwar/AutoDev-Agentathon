from functools import wraps
from typing import Any, Callable

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

from app.config import get_settings


def configure_tracing(service_name: str) -> TracerProvider:
    settings = get_settings()
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    endpoint = settings.otel_exporter_otlp_traces_endpoint
    if endpoint:
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
    trace.set_tracer_provider(provider)
    return provider


def instrument_fastapi(app: Any, provider: TracerProvider) -> None:
    FastAPIInstrumentor.instrument_app(app, tracer_provider=provider)


def traced_activity(function: Callable) -> Callable:
    tracer = trace.get_tracer("patchwork.activities")

    @wraps(function)
    async def wrapped(*args: Any, **kwargs: Any) -> Any:
        run_id = args[0] if args else kwargs.get("run_id", "unknown")
        with tracer.start_as_current_span(f"activity.{function.__name__}") as span:
            span.set_attribute("patchwork.run_id", str(run_id))
            span.set_attribute("patchwork.activity", function.__name__)
            return await function(*args, **kwargs)

    return wrapped
