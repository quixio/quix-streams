import uuid
from unittest.mock import MagicMock

import pytest
from confluent_kafka import KafkaError, KafkaException

from quixstreams.internal_producer import InternalProducer
from quixstreams.kafka.exceptions import KafkaProducerFencedError
from quixstreams.state import ChangelogProducer, ChangelogProducerFactory


class TestChangelogProducer:
    def test_produce(
        self,
        topic_manager_factory,
        internal_producer_factory,
        internal_consumer_factory,
    ):
        p_num = 2
        cf_header = "my_cf_header"
        cf = "my_cf"
        expected = {
            "key": b"my_key",
            "value": b"10",
            "headers": [(cf_header, cf.encode())],
            "partition": p_num,
        }
        topic_manager = topic_manager_factory()
        changelog = topic_manager.topic(
            name=str(uuid.uuid4()),
            key_serializer="bytes",
            value_serializer="bytes",
            create_config=topic_manager.topic_config(num_partitions=3),
        )

        producer = ChangelogProducer(
            changelog_name=changelog.name,
            partition=p_num,
            producer=internal_producer_factory(),
        )
        producer.produce(
            **{k: v for k, v in expected.items() if k in ["key", "value"]},
            headers={cf_header: cf},
        )
        producer.flush()

        consumer = internal_consumer_factory(auto_offset_reset="earliest")
        consumer.subscribe([changelog])
        message = consumer.poll(10)

        for k in expected:
            assert getattr(message, k)() == expected[k]


class TestChangelogProducerFenced:
    """
    A fenced transactional producer surfaces on the changelog produce of a
    normal checkpoint. The raw librdkafka error says nothing about the cause,
    and its traceback points at ``recovery.py``.
    """

    def _changelog_producer(self, error: KafkaError) -> ChangelogProducer:
        producer = MagicMock(spec_set=InternalProducer)
        producer.produce.side_effect = KafkaException(error)
        return ChangelogProducer(
            changelog_name="changelog__topic", partition=3, producer=producer
        )

    def test_fenced_error_explains_cause_and_settings(self):
        error = KafkaError(KafkaError._FENCED, "Producer fenced", fatal=True)
        changelog_producer = self._changelog_producer(error)

        with pytest.raises(KafkaProducerFencedError) as exc_info:
            changelog_producer.produce(key=b"key", value=b"value")

        message = str(exc_info.value)
        assert "changelog__topic" in message
        assert "checkpoint" in message
        assert "transaction.timeout.ms" in message
        assert "transactional.id" in message
        assert "Producer fenced" in message

    def test_fenced_error_keeps_the_kafka_error(self):
        """Handlers of ``KafkaException`` must see the same error as before."""
        error = KafkaError(KafkaError._FENCED, "Producer fenced", fatal=True)
        changelog_producer = self._changelog_producer(error)

        with pytest.raises(KafkaException) as exc_info:
            changelog_producer.produce(key=b"key", value=b"value")

        assert exc_info.value.args[0] is error
        assert exc_info.value.args[0].code() == KafkaError._FENCED
        assert isinstance(exc_info.value.__cause__, KafkaException)

    def test_other_kafka_errors_are_unchanged(self):
        error = KafkaError(KafkaError._MSG_TIMED_OUT, "Timed out")
        changelog_producer = self._changelog_producer(error)

        with pytest.raises(KafkaException) as exc_info:
            changelog_producer.produce(key=b"key", value=b"value")

        assert not isinstance(exc_info.value, KafkaProducerFencedError)
        assert exc_info.value.args[0] is error


class TestChangelogProducerFactory:
    def test_get_partition_producer(self, internal_producer_factory):
        changelog_name = "changelog__topic"
        producer = internal_producer_factory()

        p_num = 1

        changelog_producer = ChangelogProducerFactory(
            changelog_name=changelog_name,
            producer=producer,
        ).get_partition_producer(partition_num=p_num)
        assert changelog_producer.changelog_name == changelog_name
        assert changelog_producer.partition == p_num
