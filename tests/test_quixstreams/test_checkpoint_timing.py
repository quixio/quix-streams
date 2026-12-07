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

from quixstreams.app import Application
from quixstreams.checkpointing import Checkpoint
from quixstreams.dataframe import DataFrameRegistry
from quixstreams.internal_consumer import InternalConsumer
from quixstreams.internal_producer import InternalProducer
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
        # The transaction is open since the checkpoint was created.
        clock.advance(20)
        _add_transaction(checkpoint, clock, prepare_seconds=15)

        with caplog.at_level(logging.INFO, logger=LOGGER):
            checkpoint.commit()

        (warning,) = _records(caplog, logging.WARNING)
        assert "transaction.timeout.ms" in warning
        assert "35" in warning

    def test_no_transaction_warning_without_exactly_once(self, clock, caplog):
        checkpoint = _checkpoint(exactly_once=False, transaction_timeout=60)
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

    def _transactions(self, checkpoint, clock, prepare_seconds: list[float]):
        transactions = []
        for index, seconds in enumerate(prepare_seconds):
            tx = MagicMock(spec_set=PartitionTransaction)
            tx.failed = False
            tx.changelog_topic_partition = None
            tx.prepare.side_effect = lambda seconds=seconds, **_: clock.advance(seconds)
            transactions.append(tx)
            checkpoint._store_transactions[("stream", index, "default")] = tx
        return transactions

    def _limits(self, transactions) -> list[float]:
        return [
            tx.set_sweep_time_limit.call_args.args[0]
            if tx.set_sweep_time_limit.called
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

    def test_no_budget_when_the_timeouts_are_unknown(self, clock):
        checkpoint = _checkpoint(exactly_once=True)
        transactions = self._transactions(checkpoint, clock, [0, 0])

        checkpoint.commit()

        assert self._limits(transactions) == [None, None]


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
