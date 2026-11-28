"""Optional live Kafka E2E test (run with `RUN_KAFKA_E2E=1 pytest -m integration`)."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "shared"))


@pytest.mark.integration
@pytest.mark.skipif(os.getenv("RUN_KAFKA_E2E") != "1", reason="Set RUN_KAFKA_E2E=1 with running Kafka/Condense")
def test_kafka_smoke_placeholder() -> None:
    from confluent_kafka.admin import AdminClient
    from voltguard_core.config import load_settings
    from voltguard_core.transport import _build_kafka_base_conf

    settings = load_settings(default_transport_mode="kafka")
    admin = AdminClient(_build_kafka_base_conf(settings))
    meta = admin.list_topics(timeout=10.0)
    assert meta.topics is not None
    assert settings.topic_telemetry_raw in meta.topics
