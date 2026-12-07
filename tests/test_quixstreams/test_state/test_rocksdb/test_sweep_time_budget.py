"""
Time budget for the TTL sweep (``RocksDBOptions.max_sweep_duration``).

``max_evictions_per_flush`` bounds the sweep by count only. On slow storage
each index visit costs a point-get of unknown duration, so the time one sweep
takes has no upper bound, and the sweep runs inside the checkpoint commit.
``max_sweep_duration`` stops the sweep when the time is used; the remaining
expired entries are evicted by the next checkpoints.
"""

import itertools
import logging
from datetime import timedelta
from unittest.mock import patch

import pytest

from quixstreams.state.rocksdb import RocksDBOptions

TTL = timedelta(milliseconds=100)
PREFIX = b"pfx"
EXPIRED_KEYS = 10


def _options(**kwargs) -> RocksDBOptions:
    return RocksDBOptions(open_max_retries=0, open_retry_backoff=3.0, **kwargs)


def _checkpoint(partition, offset: int, writes: dict, timestamp: int) -> None:
    tx = partition.begin()
    for key, value in writes.items():
        tx.set(key=key, value=value, prefix=PREFIX, timestamp=timestamp, ttl=TTL)
    tx.prepare(processed_offsets={"topic": offset})
    tx.flush(changelog_offset=offset)


def _seed_expiring_keys(partition) -> None:
    """Flip into TTL mode and write EXPIRED_KEYS keys that expire at 1100."""
    _checkpoint(
        partition, 1, {f"k{i}": "v" for i in range(EXPIRED_KEYS)}, timestamp=1000
    )


def _live_keys(partition) -> int:
    main_cf = partition.get_or_create_column_family("default")
    return sum(1 for _ in main_cf.items())


def _slow_clock(seconds_per_call: float):
    """A monotonic clock that advances by a fixed step on every read."""
    counter = itertools.count()
    return lambda: next(counter) * seconds_per_call


class TestMaxSweepDurationValidation:
    def test_default_is_unlimited(self):
        assert RocksDBOptions().max_sweep_duration is None

    def test_positive_accepted(self):
        assert RocksDBOptions(max_sweep_duration=0.5).max_sweep_duration == 0.5

    @pytest.mark.parametrize("value", [0, -1, -0.5, float("nan")])
    def test_non_positive_raises(self, value):
        with pytest.raises(ValueError, match="max_sweep_duration"):
            RocksDBOptions(max_sweep_duration=value)


@pytest.mark.parametrize("tombstones", [True, False], ids=["on-path", "off-path"])
class TestSweepTimeBudget:
    def test_no_budget_evicts_everything(self, store_partition_factory, tombstones):
        options = _options(ttl_changelog_tombstones=tombstones)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            with patch(
                "quixstreams.state.rocksdb.partition.time.monotonic",
                _slow_clock(1.0),
            ):
                _checkpoint(partition, 2, {"advance": "t"}, timestamp=5000)

            assert _live_keys(partition) == 1

    def test_sweep_stops_when_budget_is_used_and_resumes(
        self, store_partition_factory, tombstones
    ):
        options = _options(ttl_changelog_tombstones=tombstones, max_sweep_duration=3.5)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)

            # Each clock read is 1 s, so a 3.5 s budget allows a few visits only.
            with patch(
                "quixstreams.state.rocksdb.partition.time.monotonic",
                _slow_clock(1.0),
            ):
                _checkpoint(partition, 2, {"advance": "t"}, timestamp=5000)
            after_first = _live_keys(partition) - 1  # minus the "advance" key
            assert 0 < after_first < EXPIRED_KEYS

            # The next checkpoints continue where the sweep stopped.
            for offset in range(3, 3 + EXPIRED_KEYS):
                with patch(
                    "quixstreams.state.rocksdb.partition.time.monotonic",
                    _slow_clock(1.0),
                ):
                    _checkpoint(partition, offset, {"advance": "t"}, timestamp=5000)
            assert _live_keys(partition) == 1

    def test_sweep_always_makes_progress(self, store_partition_factory, tombstones):
        """
        A budget smaller than one visit must still evict one entry per sweep.
        Otherwise a slow disk would stop expiry completely.
        """
        options = _options(
            ttl_changelog_tombstones=tombstones, max_sweep_duration=0.001
        )
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            with patch(
                "quixstreams.state.rocksdb.partition.time.monotonic",
                _slow_clock(60.0),
            ):
                _checkpoint(partition, 2, {"advance": "t"}, timestamp=5000)

            assert _live_keys(partition) == EXPIRED_KEYS  # 10 - 1 evicted + "advance"


def _sweep_logs(caplog, level: int) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == level and r.getMessage().startswith("TTL sweep")
    ]


@pytest.mark.parametrize("tombstones", [True, False], ids=["on-path", "off-path"])
class TestSweepLogging:
    """
    A slow sweep, or a sweep that the time budget stopped, must be visible at
    INFO level with its duration and counts. A fast sweep stays at DEBUG level.
    """

    def test_fast_sweep_is_not_logged_at_info(
        self, store_partition_factory, tombstones, caplog
    ):
        options = _options(ttl_changelog_tombstones=tombstones)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            with caplog.at_level(logging.DEBUG):
                _checkpoint(partition, 2, {"advance": "t"}, timestamp=5000)

        assert _sweep_logs(caplog, logging.INFO) == []
        (message,) = _sweep_logs(caplog, logging.DEBUG)
        assert f"visited={EXPIRED_KEYS}" in message

    def test_slow_sweep_is_logged_at_info(
        self, store_partition_factory, tombstones, caplog
    ):
        options = _options(ttl_changelog_tombstones=tombstones)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            with (
                caplog.at_level(logging.INFO),
                patch(
                    "quixstreams.state.rocksdb.partition.time.monotonic",
                    _slow_clock(1.0),
                ),
            ):
                _checkpoint(partition, 2, {"advance": "t"}, timestamp=5000)

        (message,) = _sweep_logs(caplog, logging.INFO)
        assert f"{EXPIRED_KEYS} expired entries" in message
        assert f"visited={EXPIRED_KEYS}" in message
        assert "duration=" in message
        assert "stopped_by=none" in message

    def test_sweep_stopped_by_time_budget_is_logged_at_info(
        self, store_partition_factory, tombstones, caplog
    ):
        options = _options(ttl_changelog_tombstones=tombstones, max_sweep_duration=3.5)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            with (
                caplog.at_level(logging.INFO),
                patch(
                    "quixstreams.state.rocksdb.partition.time.monotonic",
                    _slow_clock(1.0),
                ),
            ):
                _checkpoint(partition, 2, {"advance": "t"}, timestamp=5000)

        (message,) = _sweep_logs(caplog, logging.INFO)
        assert "stopped_by=max_sweep_duration" in message


def _checkpoint_with_limit(
    partition, offset: int, limit: float, force: bool = False
) -> None:
    """A checkpoint that hands the partition a share of the checkpoint budget."""
    tx = partition.begin()
    tx.set(key="advance", value="t", prefix=PREFIX, timestamp=5000, ttl=TTL)
    tx.set_sweep_time_limit(limit, force=force)
    tx.prepare(processed_offsets={"topic": offset})
    tx.flush(changelog_offset=offset)


@pytest.mark.parametrize("tombstones", [True, False], ids=["on-path", "off-path"])
class TestSweepCheckpointTimeLimit:
    """
    ``set_sweep_time_limit()`` gives the sweep the share of the checkpoint
    budget. It applies when ``max_sweep_duration`` is not set.
    """

    def test_checkpoint_limit_stops_the_sweep(
        self, store_partition_factory, tombstones, caplog
    ):
        options = _options(ttl_changelog_tombstones=tombstones)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            with (
                caplog.at_level(logging.INFO),
                patch(
                    "quixstreams.state.rocksdb.partition.time.monotonic",
                    _slow_clock(1.0),
                ),
            ):
                _checkpoint_with_limit(partition, 2, limit=3.5)

            assert 0 < _live_keys(partition) - 1 < EXPIRED_KEYS
        (message,) = _sweep_logs(caplog, logging.INFO)
        assert "stopped_by=checkpoint_time_budget" in message

    def test_zero_limit_still_makes_progress(self, store_partition_factory, tombstones):
        options = _options(ttl_changelog_tombstones=tombstones)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            _checkpoint_with_limit(partition, 2, limit=0.0)

            assert _live_keys(partition) == EXPIRED_KEYS  # 10 - 1 evicted + "advance"

    def test_explicit_max_sweep_duration_wins(
        self, store_partition_factory, tombstones
    ):
        options = _options(ttl_changelog_tombstones=tombstones, max_sweep_duration=3600)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            _checkpoint_with_limit(partition, 2, limit=0.0)

            assert _live_keys(partition) == 1

    def test_forced_limit_replaces_max_sweep_duration(
        self, store_partition_factory, tombstones
    ):
        """On a revoke the checkpoint forces a zero limit on every store."""
        options = _options(ttl_changelog_tombstones=tombstones, max_sweep_duration=3600)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            _checkpoint_with_limit(partition, 2, limit=0.0, force=True)
            assert _live_keys(partition) == EXPIRED_KEYS  # 10 - 1 evicted + "advance"

            # The next checkpoint uses max_sweep_duration again.
            _checkpoint(partition, 3, {"advance": "t"}, timestamp=5000)
            assert _live_keys(partition) == 1

    def test_sweep_phase(self, store_partition_factory, tombstones):
        options = _options(ttl_changelog_tombstones=tombstones)
        with store_partition_factory(options=options) as partition:
            # No TTL write yet: the store has no expiry index.
            tx = partition.begin()
            tx.set(key="k", value="v", prefix=PREFIX)
            assert tx.sweep_phase is None
            del tx

            _seed_expiring_keys(partition)
            tx = partition.begin()
            assert tx.sweep_phase is None  # read-only
            tx.set(key="k", value="v", prefix=PREFIX, timestamp=5000, ttl=TTL)
            assert tx.sweep_phase == ("prepare" if tombstones else "flush")

    def test_limit_does_not_carry_over_to_the_next_checkpoint(
        self, store_partition_factory, tombstones
    ):
        options = _options(ttl_changelog_tombstones=tombstones)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            _checkpoint_with_limit(partition, 2, limit=0.0)
            # A checkpoint that sets no limit (for example a direct use of the
            # store) sweeps without a time limit.
            _checkpoint(partition, 3, {"advance": "t"}, timestamp=5000)

            assert _live_keys(partition) == 1


class TestSweepLimitAtFlush:
    """
    With ``ttl_changelog_tombstones=False`` the sweep runs at flush time. The
    checkpoint sets the share again before the flush, when it knows how much
    of the budget is left.
    """

    def test_limit_set_after_prepare_applies_to_the_flush_time_sweep(
        self, store_partition_factory
    ):
        options = _options(ttl_changelog_tombstones=False)
        with store_partition_factory(options=options) as partition:
            _seed_expiring_keys(partition)
            tx = partition.begin()
            tx.set(key="advance", value="t", prefix=PREFIX, timestamp=5000, ttl=TTL)
            tx.set_sweep_time_limit(3600)
            tx.prepare(processed_offsets={"topic": 2})
            tx.set_sweep_time_limit(0.0)
            tx.flush(changelog_offset=2)

            assert _live_keys(partition) == EXPIRED_KEYS  # 10 - 1 evicted + "advance"


class TestOptionsCompatibility:
    def test_custom_options_without_max_sweep_duration_still_work(
        self, store_partition_factory
    ):
        """A custom options class written for an earlier release has no such field."""

        class OlderOptions:
            def __init__(self):
                self._options = RocksDBOptions(open_max_retries=0)

            def __getattr__(self, name):
                if name == "max_sweep_duration":
                    raise AttributeError(name)
                return getattr(self._options, name)

        with store_partition_factory(options=OlderOptions()) as partition:
            tx = partition.begin()
            tx.set(key="k", value="v", prefix=b"p")
            tx.prepare(processed_offsets={"topic": 1})
            tx.flush(changelog_offset=1)
            assert partition.begin().get(key="k", prefix=b"p") == "v"
