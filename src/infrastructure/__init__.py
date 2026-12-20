"""Infrastructure layer: adapters that implement application ports (DB, Kafka, Redis, config).

Dependency rule: may import `application` and `domain`. Never imports `interfaces`.
"""
