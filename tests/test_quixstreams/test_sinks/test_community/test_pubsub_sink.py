from unittest.mock import MagicMock

import pytest
from google.cloud.pubsub_v1.publisher.futures import Future

from quixstreams.sinks.base import SinkBackpressureError
from quixstreams.sinks.community.pubsub import PubSubSink


@pytest.fixture
def sink():
    instance = PubSubSink(project_id="project", topic_id="topic", flush_timeout=0.1)
    instance._client = MagicMock()
    instance._client.publish.side_effect = published
    return instance


def published(**_):
    future = Future()
    future.set_result("message-id")
    return future


def failed(**_):
    future = Future()
    future.set_exception(RuntimeError("publish failed"))
    return future


def pending(**_):
    return Future()


def add_record(sink, partition=0):
    sink.add(
        value={"field": "value"},
        key=b"key",
        timestamp=0,
        headers=[],
        topic="test-topic",
        partition=partition,
        offset=0,
    )


def test_flush_drops_published_futures(sink):
    add_record(sink, partition=0)
    add_record(sink, partition=1)
    sink.flush()
    assert sink._client.publish.call_count == 2
    assert not sink._futures


@pytest.mark.parametrize("publish", [failed, pending])
def test_flush_recovers_after_failed_publish(sink, publish):
    sink._client.publish.side_effect = publish
    add_record(sink, partition=0)
    add_record(sink, partition=1)
    with pytest.raises(SinkBackpressureError):
        sink.flush()

    # The checkpoint is replayed, so the messages are published again.
    sink._client.publish.side_effect = published
    add_record(sink, partition=0)
    add_record(sink, partition=1)
    sink.flush()
    assert not sink._futures
