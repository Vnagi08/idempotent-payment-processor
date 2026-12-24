"""PrometheusMetrics: the Metrics port backed by prometheus_client.

Series (scraped from GET /metrics on the API and on the worker's metrics port):

    events_received_total{result}        counter    API verdicts: accepted, invalid_signature,
                                                    invalid_payload, queue_unavailable
    events_processed_total               counter    effects committed
    duplicates_skipped_total{layer}      counter    redis (fast path) | db (UNIQUE constraint)
    retries_total{operation}             counter    process | dead_letter
    dlq_total{error_type}                counter    messages parked in the DLQ
    processing_seconds{outcome}          histogram  one message: received -> final outcome
    worker_crashes_total                 counter    consume loop died and was restarted
    redis_unavailable_total{operation}   counter    degraded-mode fallbacks

Counters only go up (rates come from Prometheus: rate(x[1m])); the histogram's
buckets let Prometheus compute p50/p95/p99 across all worker replicas.
"""

from __future__ import annotations

from prometheus_client import REGISTRY, CollectorRegistry, Counter, Histogram

from application.observability import DuplicateLayer

# Seconds. From a Redis-only duplicate skip (~ms) to a long retry sequence.
PROCESSING_BUCKETS = (0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30)


class PrometheusMetrics:
    def __init__(self, registry: CollectorRegistry = REGISTRY) -> None:
        self._received = Counter(
            "events_received_total",
            "Webhooks received, by API verdict",
            ["result"],
            registry=registry,
        )
        self._processed = Counter(
            "events_processed_total", "Event effects committed", registry=registry
        )
        self._duplicates = Counter(
            "duplicates_skipped_total",
            "Duplicate deliveries skipped, by the layer that caught them",
            ["layer"],
            registry=registry,
        )
        self._retries = Counter(
            "retries_total",
            "Transient failures that were retried",
            ["operation"],
            registry=registry,
        )
        self._dlq = Counter(
            "dlq_total",
            "Messages sent to the dead-letter queue",
            ["error_type"],
            registry=registry,
        )
        self._processing = Histogram(
            "processing_seconds",
            "Time from receiving a message to its final outcome",
            ["outcome"],
            buckets=PROCESSING_BUCKETS,
            registry=registry,
        )
        self._crashes = Counter(
            "worker_crashes_total",
            "Consume-loop crashes (restarted in process)",
            registry=registry,
        )
        self._redis_unavailable = Counter(
            "redis_unavailable_total",
            "Redis calls that failed; processing went on degraded",
            ["operation"],
            registry=registry,
        )
        # Pre-create the label values we know, so the series exist (at 0) from startup:
        # rate() and absent-series alerts behave better than with series that appear late.
        for layer in ("redis", "db"):
            self._duplicates.labels(layer)
        for operation in ("process", "dead_letter"):
            self._retries.labels(operation)

    def event_received(self, result: str) -> None:
        self._received.labels(result).inc()

    def event_processed(self) -> None:
        self._processed.inc()

    def duplicate_skipped(self, layer: DuplicateLayer) -> None:
        self._duplicates.labels(layer).inc()

    def retried(self, operation: str) -> None:
        self._retries.labels(operation).inc()

    def dead_lettered(self, error_type: str) -> None:
        self._dlq.labels(error_type).inc()

    def observe_processing(self, seconds: float, outcome: str) -> None:
        self._processing.labels(outcome).observe(seconds)

    def worker_crashed(self) -> None:
        self._crashes.inc()

    def redis_unavailable(self, operation: str) -> None:
        self._redis_unavailable.labels(operation).inc()


_instances: dict[int, PrometheusMetrics] = {}


def metrics_for(registry: CollectorRegistry = REGISTRY) -> PrometheusMetrics:
    """One PrometheusMetrics per registry: a series can be registered only once, so app
    factories called repeatedly (tests, uvicorn --reload) share the same collectors."""
    key = id(registry)
    if key not in _instances:
        _instances[key] = PrometheusMetrics(registry)
    return _instances[key]
