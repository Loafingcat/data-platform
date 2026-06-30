"""S9: assigned_partitions()의 파티션 배정 규칙 단위 테스트. 외부 의존성 없음."""

import os

import pytest

from streaming.kafka_to_timescaledb import assigned_partitions


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.delenv("KAFKA_ASSIGNED_PARTITIONS", raising=False)
    monkeypatch.delenv("POD_NAME", raising=False)


def test_no_env_set_means_full_topic_subscribe(monkeypatch):
    assert assigned_partitions() is None


def test_explicit_env_overrides_everything(monkeypatch):
    monkeypatch.setenv("KAFKA_ASSIGNED_PARTITIONS", "0,2")
    monkeypatch.setenv("POD_NAME", "platform-streaming-1")
    assert assigned_partitions() == [0, 2]


def test_statefulset_ordinal_becomes_partition_number(monkeypatch):
    monkeypatch.setenv("POD_NAME", "platform-streaming-2")
    assert assigned_partitions() == [2]


def test_pod_name_without_ordinal_suffix_falls_back_to_full_subscribe(monkeypatch):
    monkeypatch.setenv("POD_NAME", "platform-streaming")
    assert assigned_partitions() is None
