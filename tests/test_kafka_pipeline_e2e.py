"""Optional live Kafka E2E test (run with `RUN_KAFKA_E2E=1 pytest -m integration`)."""

from __future__ import annotations

import os
import pytest


@pytest.mark.integration
@pytest.mark.skipif(os.getenv("RUN_KAFKA_E2E") != "1", reason="Set RUN_KAFKA_E2E=1 with running Kafka/Condense")
def test_kafka_smoke_placeholder() -> None:
    from confluent_kafka.admin import AdminClient
    from voltguard_core.config import load_settings

    settings = load_settings()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    meta = admin.list_topics(timeout=5.0)
    assert meta.topics is not None
