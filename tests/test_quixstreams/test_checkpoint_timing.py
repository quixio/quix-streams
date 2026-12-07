"""
Commit timing logs of ``Checkpoint.commit()``.

A slow commit can exceed ``transaction.timeout.ms`` or ``max.poll.interval.ms``.
These Kafka-free tests check that a slow commit says where the time went, and
that the application warns before it reaches either timeout.
"""

import itertools
import logging
from unittest.mock import MagicMock, patch

import pytest
from confluent_kafka import KafkaError, KafkaException

from quixstreams.app import Application
from quixstreams.checkpointing import Checkpoint
from quixstreams.dataframe import DataFrameRegistry
from quixstreams.internal_consumer import InternalConsumer
from quixstreams.internal_producer import InternalProducer
from quixstreams.kafka.exceptions import KafkaProducerFencedError
from quixstreams.processing import ProcessingContext
from quixstreams.sinks import SinkManager
from quixstreams.state import StateStoreManager
from quixstreams.state.base import PartitionTransaction

LOGGER = "quixstreams.checkpointing.checkpoint"


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float):
        self.now += seconds


@pytest.fixture()
def clock():
    clock = FakeClock()
    with patch("quixstreams.checkpointing.checkpoint.time.monotonic", clock):
        yield clock


def _checkpoint(exactly_once: bool = False, **kwargs) -> Checkpoint:
    producer = MagicMock(spec_set=InternalProducer)
    producer.flush.return_value = 0
    producer.offsets = {}
    consumer = MagicMock(spec_set=InternalConsumer)
    consumer.commit.return_value = []
    registry = MagicMock(spec_set=DataFrameRegistry)
    registry.get_topics_for_stream_id.return_value = []
    return Checkpoint(
        commit_interval=1,
        producer=producer,
        consumer=consumer,
        state_manager=MagicMock(spec_set=StateStoreManager),
        sink_manager=SinkManager(),
        dataframe_registry=registry,
        exactly_once=exactly_once,
        **kwargs,
    )


def _add_transaction(checkpoint: Checkpoint, clock: FakeClock, prepare_seconds: float):
    tx = MagicMock(spec_set=PartitionTransaction)
    tx.failed = False
    tx.changelog_topic_partition = None
    tx.sweep_phase = "prepare"
    tx.prepare.side_effect = lambda **_: clock.advance(prepare_seconds)
    checkpoint._store_transactions = {("stream", 0, "default"): tx}
    return tx


def _records(caplog, level: int) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == LOGGER and r.levelno == level
    ]


class TestCheckpointCommitTiming:
    def test_fast_commit_is_not_logged_at_info(self, clock, caplog):
        checkpoint = _checkpoint()
        _add_transaction(checkpoint, clock, prepare_seconds=0.01)

        with caplog.at_level(logging.INFO, logger=LOGGER):
            checkpoint.commit()

        assert _records(caplog, logging.INFO) == []
        assert _records(caplog, logging.WARNING) == []

    def test_slow_commit_logs_time_per_phase_at_info(self, clock, caplog):
        checkpoint = _checkpoint()
        _add_transaction(checkpoint, clock, prepare_seconds=2.5)

        with caplog.at_level(logging.INFO, logger=LOGGER):
            checkpoint.commit()

        (message,) = _records(caplog, logging.INFO)
        assert "2.50s" in message
        assert "state_prepare=2.50s" in message
        for phase in ("sinks", "producer_flush", "offsets_commit", "state_flush"):
            assert f"{phase}=0.00s" in message

    def test_failed_commit_still_logs_timing(self, clock, caplog):
        checkpoint = _checkpoint()
        tx = _add_transaction(checkpoint, clock, prepare_seconds=0)

        def slow_failure(**_):
            clock.advance(70)
            raise RuntimeError("producer fenced")

        tx.prepare.side_effect = slow_failure

        with caplog.at_level(logging.INFO, logger=LOGGER):
            with pytest.raises(RuntimeError, match="producer fenced"):
                checkpoint.commit()

        (message,) = _records(caplog, logging.INFO)
        assert "70.00s" in message

    def test_warns_when_commit_is_close_to_max_poll_interval(self, clock, caplog):
        checkpoint = _checkpoint(max_poll_interval=300)
        _add_transaction(checkpoint, clock, prepare_seconds=151)

        with caplog.at_level(logging.INFO, logger=LOGGER):
            checkpoint.commit()

        (warning,) = _records(caplog, logging.WARNING)
        assert "max.poll.interval.ms" in warning
        assert "151" in warning

    def test_warns_when_transaction_is_close_to_its_timeout(self, clock, caplog):
        checkpoint = _checkpoint(exactly_once=True, transaction_timeout=60)
        checkpoint.store_offset("topic", 0, 1)
        clock.advance(20)
        _add_transaction(checkpoint, clock, prepare_seconds=15)

        with caplog.at_level(logging.INFO, logger=LOGGER):
            checkpoint.commit()

        (warning,) = _records(caplog, logging.WARNING)
        assert "transaction.timeout.ms" in warning
        assert "35" in warning

    def test_time_before_the_first_message_is_not_transaction_time(self, clock, caplog):
        """
        A state recovery can run between the creation of the checkpoint and
        the first message. The broker starts its timer at the first produce.
        """
        checkpoint = _checkpoint(exactly_once=True, transaction_timeout=60)
        clock.advance(100)
        checkpoint.store_offset("topic", 0, 1)
        _add_transaction(checkpoint, clock, prepare_seconds=1)

        with caplog.at_level(logging.INFO, logger=LOGGER):
            checkpoint.commit()

        assert _records(caplog, logging.WARNING) == []

    def test_no_transaction_warning_without_exactly_once(self, clock, caplog):
        checkpoint = _checkpoint(exactly_once=False, transaction_timeout=60)
        checkpoint.store_offset("topic", 0, 1)
        clock.advance(20)
        _add_transaction(checkpoint, clock, prepare_seconds=15)

        with caplog.at_level(logging.INFO, logger=LOGGER):
            checkpoint.commit()

        assert _records(caplog, logging.WARNING) == []


class TestCheckpointSweepBudget:
    """
    Without an explicit ``max_sweep_duration``, the TTL sweeps of one checkpoint
    share a time budget derived from the timeout that a slow commit can exceed.
    Each store partition gets a fair share of the time that is left.
    """

    @pytest.fixture(autouse=True)
    def rotation_from_zero(self):
        with patch(
            "quixstreams.checkpointing.checkpoint._sweep_rotation", itertools.count()
        ):
            yield

    def _transactions(
        self, checkpoint, clock, prepare_seconds: list[float], phase="prepare"
    ):
        transactions = []
        for index, seconds in enumerate(prepare_seconds):
            tx = MagicMock(spec_set=PartitionTransaction)
            tx.failed = False
            tx.changelog_topic_partition = None
            tx.sweep_phase = phase
            tx.prepare.side_effect = lambda seconds=seconds, **_: clock.advance(seconds)
            transactions.append(tx)
            checkpoint._store_transactions[("stream", index, "default")] = tx
        return transactions

    def _limits(self, transactions, call: int = 0) -> list[float]:
        """The limits set before prepare (call 0) or before flush (call 1)."""
        return [
            tx.set_sweep_time_limit.call_args_list[call].args[0]
            if len(tx.set_sweep_time_limit.call_args_list) > call
            else None
            for tx in transactions
        ]

    def test_exactly_once_budget_comes_from_transaction_timeout(self, clock):
        checkpoint = _checkpoint(
            exactly_once=True, transaction_timeout=60, max_poll_interval=300
        )
        transactions = self._transactions(checkpoint, clock, [0, 0, 0])

        checkpoint.commit()

        # 25% of 60 s = 15 s for the checkpoint. Unused time moves to the
        # partitions that follow.
        assert self._limits(transactions) == [5.0, 7.5, 15.0]

    def test_at_least_once_budget_comes_from_max_poll_interval(self, clock):
        checkpoint = _checkpoint(
            exactly_once=False, transaction_timeout=60, max_poll_interval=300
        )
        transactions = self._transactions(checkpoint, clock, [0, 0, 0])

        checkpoint.commit()

        assert self._limits(transactions) == [25.0, 37.5, 75.0]

    def test_slow_partition_cannot_use_the_share_of_the_others(self, clock):
        checkpoint = _checkpoint(exactly_once=True, transaction_timeout=60)
        # The first partition gets 5 s and (with its changelog writes) uses 6 s.
        transactions = self._transactions(checkpoint, clock, [6, 1, 0])

        checkpoint.commit()

        assert self._limits(transactions) == [5.0, 4.5, 8.0]

    def test_used_up_budget_gives_zero_not_negative(self, clock):
        checkpoint = _checkpoint(exactly_once=True, transaction_timeout=60)
        transactions = self._transactions(checkpoint, clock, [20, 0])

        checkpoint.commit()

        assert self._limits(transactions) == [7.5, 0.0]

    def test_first_served_partition_rotates_between_checkpoints(self, clock):
        """
        The share is fixed before a partition starts, so only the partitions
        that come later get the time that earlier ones did not use. The order
        rotates, so each partition is the last one (with the largest share) in
        turn.
        """
        last_served = []
        for _ in range(4):
            checkpoint = _checkpoint(exactly_once=True, transaction_timeout=60)
            transactions = self._transactions(checkpoint, clock, [0, 0, 0])
            checkpoint.commit()
            limits = self._limits(transactions)
            assert sorted(limits) == [5.0, 7.5, 15.0]
            last_served.append(limits.index(15.0))

        assert last_served == [2, 0, 1, 2]

    def test_order_does_not_rotate_without_a_budget(self, clock):
        order = []
        for _ in range(2):
            checkpoint = _checkpoint(exactly_once=True)
            transactions = self._transactions(checkpoint, clock, [0, 0, 0])
            for index, tx in enumerate(transactions):
                tx.prepare.side_effect = lambda index=index, **_: order.append(index)
            checkpoint.commit()

        assert order == [0, 1, 2, 0, 1, 2]

    def test_flush_time_sweeps_share_a_budget(self, clock):
        """
        With ``ttl_changelog_tombstones=False`` a store sweeps at flush time.
        Those sweeps must share a budget too, not get one full share each.
        """
        checkpoint = _checkpoint(exactly_once=True, transaction_timeout=60)
        transactions = self._transactions(checkpoint, clock, [0, 0, 0], phase="flush")
        for tx, seconds in zip(transactions, [2, 1, 0]):
            tx.flush.side_effect = lambda seconds=seconds, **_: clock.advance(seconds)

        checkpoint.commit()

        assert self._limits(transactions, call=1) == [5.0, 6.5, 12.0]

    def test_flush_time_budget_starts_at_the_flush_step(self, clock):
        """
        The changelog produce and the producer flush come before the state
        flush. Their time must not leave the flush-time sweeps with nothing.
        """
        checkpoint = _checkpoint(exactly_once=True, transaction_timeout=60)
        transactions = self._transactions(checkpoint, clock, [10, 10], phase="flush")
        checkpoint._producer.flush.side_effect = lambda **_: clock.advance(16) or 0

        checkpoint.commit()

        assert self._limits(transactions, call=1) == [7.5, 15.0]

    def test_only_transactions_that_sweep_take_a_share(self, clock):
        """
        A store without TTL, or a transaction that only read state, removes no
        expired entries. It must not take time from the stores that do.
        """
        checkpoint = _checkpoint(exactly_once=True, transaction_timeout=60)
        transactions = self._transactions(checkpoint, clock, [0, 0, 0, 0])
        for tx in transactions[:2]:
            tx.sweep_phase = None
        transactions[2].sweep_phase = "flush"

        checkpoint.commit()

        assert self._limits(transactions)[3] == 15.0
        assert self._limits(transactions, call=1)[2] == 15.0

    @pytest.mark.parametrize("timeouts", [{}, {"transaction_timeout": 60}])
    def test_revoke_gives_the_sweeps_no_time(self, clock, timeouts):
        """
        A revoke runs inside the rebalance callback with its own short budget,
        and the next owner waits for the store lock. The sweep can wait.
        """
        checkpoint = _checkpoint(exactly_once=True, **timeouts)
        transactions = self._transactions(checkpoint, clock, [0, 0])

        checkpoint.commit(revoking=True)

        assert self._limits(transactions, call=0) == [0.0, 0.0]
        assert self._limits(transactions, call=1) == [0.0, 0.0]
        # ``force`` makes the zero limit replace an explicit max_sweep_duration.
        for tx in transactions:
            for call in tx.set_sweep_time_limit.call_args_list:
                assert call.kwargs == {"force": True}

    def test_normal_commit_does_not_force_the_limit(self, clock):
        checkpoint = _checkpoint(exactly_once=True, transaction_timeout=60)
        (tx,) = self._transactions(checkpoint, clock, [0])

        checkpoint.commit()

        for call in tx.set_sweep_time_limit.call_args_list:
            assert call.kwargs == {"force": False}

    def test_no_budget_when_the_timeouts_are_unknown(self, clock):
        checkpoint = _checkpoint(exactly_once=True)
        transactions = self._transactions(checkpoint, clock, [0, 0])

        checkpoint.commit()

        assert self._limits(transactions) == [None, None]


class TestCheckpointFencedProducer:
    """
    A fenced transactional producer fails the commit with a raw librdkafka
    error: ``_FENCED`` from the producer flush or the transaction commit, or
    ``_FATAL`` from the next produce. The checkpoint explains it.
    """

    FENCED = KafkaError(KafkaError._FENCED, "Producer fenced", fatal=True)
    FATAL = KafkaError(KafkaError._FATAL, "Local: Fatal error", fatal=True)

    def _assert_explained(self, exc: Exception, error: KafkaError):
        assert isinstance(exc, KafkaProducerFencedError)
        # Handlers of KafkaException see the same error as before.
        assert isinstance(exc, KafkaException)
        assert exc.args[0] is error
        message = str(exc)
        assert "transaction.timeout.ms" in message
        assert "transactional.id" in message
        assert error.str() in message

    def test_fenced_at_producer_flush(self, clock):
        checkpoint = _checkpoint(exactly_once=True)
        checkpoint._producer.flush.side_effect = KafkaException(self.FENCED)

        with pytest.raises(KafkaException) as exc_info:
            checkpoint.commit()

        self._assert_explained(exc_info.value, self.FENCED)

    def test_fenced_at_producer_flush_as_system_error(self, clock):
        """
        With a real broker, the flush of a fenced producer fails with a
        ``SystemError`` from confluent-kafka. The ``KafkaException`` with
        ``_FENCED`` is its cause (seen with confluent-kafka 2.15.1).
        """
        checkpoint = _checkpoint(exactly_once=True)
        system_error = SystemError("<method 'code' ...> returned a result")
        system_error.__cause__ = KafkaException(self.FENCED)
        checkpoint._producer.flush.side_effect = system_error

        with pytest.raises(KafkaException) as exc_info:
            checkpoint.commit()

        self._assert_explained(exc_info.value, self.FENCED)

    def test_other_system_errors_are_unchanged(self, clock):
        checkpoint = _checkpoint(exactly_once=True)
        error = SystemError("not from Kafka")
        checkpoint._producer.flush.side_effect = error

        with pytest.raises(SystemError) as exc_info:
            checkpoint.commit()

        assert exc_info.value is error

    def test_fenced_at_transaction_commit(self, clock):
        checkpoint = _checkpoint(exactly_once=True)
        checkpoint._producer.commit_transaction.side_effect = KafkaException(
            self.FENCED
        )

        with pytest.raises(KafkaException) as exc_info:
            checkpoint.commit()

        self._assert_explained(exc_info.value, self.FENCED)

    def test_fatal_error_at_changelog_produce(self, clock):
        checkpoint = _checkpoint(exactly_once=True)
        tx = _add_transaction(checkpoint, clock, prepare_seconds=0)
        tx.prepare.side_effect = KafkaException(self.FATAL)

        with pytest.raises(KafkaException) as exc_info:
            checkpoint.commit()

        self._assert_explained(exc_info.value, self.FATAL)

    def test_fatal_error_without_transactions_is_unchanged(self, clock):
        """Without exactly-once the producer has no transactions to fence."""
        checkpoint = _checkpoint(exactly_once=False)
        error = KafkaException(self.FATAL)
        checkpoint._producer.flush.side_effect = error

        with pytest.raises(KafkaException) as exc_info:
            checkpoint.commit()

        assert exc_info.value is error

    @pytest.mark.parametrize(
        "error",
        [
            KafkaException("a plain string"),
            KafkaException(),
            KafkaException(FENCED),
        ],
        ids=["string-arg", "no-args", "fenced-in-a-sink"],
    )
    def test_kafka_exception_from_a_sink_is_unchanged(self, clock, error):
        """
        A sink can raise any ``KafkaException`` from its own client. It is not
        an error of the transactional producer of the application.
        """
        checkpoint = _checkpoint(exactly_once=True)
        sink = MagicMock()
        sink.flush.side_effect = error
        checkpoint._sink_manager = MagicMock(sinks=[sink])

        with pytest.raises(KafkaException) as exc_info:
            checkpoint.commit()

        assert exc_info.value is error

    def test_kafka_exception_without_a_kafka_error_is_unchanged(self, clock):
        checkpoint = _checkpoint(exactly_once=True)
        error = KafkaException("a plain string")
        checkpoint._producer.flush.side_effect = error

        with pytest.raises(KafkaException) as exc_info:
            checkpoint.commit()

        assert exc_info.value is error

    def test_other_kafka_errors_are_unchanged(self, clock):
        checkpoint = _checkpoint(exactly_once=True)
        error = KafkaException(KafkaError(KafkaError._TIMED_OUT, "Timed out"))
        checkpoint._producer.commit_transaction.side_effect = error

        with pytest.raises(KafkaException) as exc_info:
            checkpoint.commit()

        assert exc_info.value is error


class TestProcessingContextExit:
    """
    When the application stops because of an error, the abort of the Kafka
    transaction can fail too (a fenced producer rejects it). That second
    error must not replace the error that stopped the application.
    """

    def _context(self) -> ProcessingContext:
        return ProcessingContext(
            commit_interval=1,
            producer=MagicMock(spec_set=InternalProducer),
            consumer=MagicMock(spec_set=InternalConsumer),
            state_manager=MagicMock(spec_set=StateStoreManager),
            sink_manager=MagicMock(spec_set=SinkManager),
            dataframe_registry=MagicMock(spec_set=DataFrameRegistry),
            exactly_once=True,
        )

    def test_failed_abort_does_not_replace_the_original_error(self, caplog):
        context = self._context()
        fenced = KafkaException(KafkaError(KafkaError._FENCED, "fenced", fatal=True))
        context.producer.abort_transaction.side_effect = fenced
        original = KafkaProducerFencedError(fenced.args[0], "explained")

        with caplog.at_level(logging.WARNING):
            with pytest.raises(KafkaProducerFencedError) as exc_info:
                with context:
                    raise original

        assert exc_info.value is original
        assert "abort" in caplog.text

    def test_failed_abort_without_another_error_is_raised(self):
        context = self._context()
        error = KafkaException(KafkaError(KafkaError._TIMED_OUT, "Timed out"))
        context.producer.abort_transaction.side_effect = error

        with pytest.raises(KafkaException) as exc_info:
            with context:
                pass

        assert exc_info.value is error


class TestApplicationConfigTimeouts:
    def test_transaction_timeout_default(self):
        app = Application(broker_address="localhost:9092", consumer_group="group")
        assert app.config.transaction_timeout == 60.0

    def test_transaction_timeout_from_producer_extra_config(self):
        app = Application(
            broker_address="localhost:9092",
            consumer_group="group",
            producer_extra_config={"transaction.timeout.ms": 300000},
        )
        assert app.config.transaction_timeout == 300.0

    def test_timeouts_given_as_strings(self):
        """librdkafka accepts config values as strings."""
        app = Application(
            broker_address="localhost:9092",
            consumer_group="group",
            producer_extra_config={"transaction.timeout.ms": "120000"},
            consumer_extra_config={"max.poll.interval.ms": "600000"},
        )
        assert app.config.transaction_timeout == 120.0
        assert app.config.flush_timeout == 600.0
