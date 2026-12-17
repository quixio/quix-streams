from typing import Optional
from unittest.mock import MagicMock

import pytest

from quixstreams.internal_producer import InternalProducer
from quixstreams.models.watermarks import (
    WATERMARK_HEADER,
    WatermarkMarker,
    is_watermark_marker,
)
from quixstreams.processing.watermarking import WatermarkManager


class FakeClock:
    def __init__(self, now: float = 1000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float):
        self.now += seconds


def fake_topic(name: str, num_partitions: int):
    topic = MagicMock()
    topic.name = name
    topic.broker_config.num_partitions = num_partitions
    return topic


@pytest.fixture()
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture()
def producer() -> MagicMock:
    return MagicMock(spec_set=InternalProducer)


@pytest.fixture()
def manager_factory(producer, clock):
    def factory(**kwargs) -> WatermarkManager:
        kwargs.setdefault("producer", producer)
        kwargs.setdefault("clock", clock)
        return WatermarkManager(**kwargs)

    return factory


def advanced(manager: WatermarkManager) -> dict[tuple[str, int], int]:
    return {(topic, partition): ts for topic, partition, ts in manager.advance()}


class TestWatermarkMarker:
    def test_roundtrip(self):
        marker = WatermarkMarker(topic="in", partition=3, timestamp=123, idle=False)
        assert WatermarkMarker.loads(marker.dumps()) == marker

    def test_roundtrip_idle_without_timestamp(self):
        marker = WatermarkMarker(topic="in", partition=0, timestamp=None, idle=True)
        assert WatermarkMarker.loads(marker.dumps()) == marker

    def test_is_watermark_marker(self):
        marker = WatermarkMarker(topic="in", partition=0, timestamp=1)
        assert is_watermark_marker(marker.headers)
        assert is_watermark_marker([("other", b"1"), (WATERMARK_HEADER, b"1")])
        assert not is_watermark_marker(None)
        assert not is_watermark_marker([])
        assert not is_watermark_marker([("other", b"1")])


class TestWatermarkManagerInit:
    def test_invalid_idle_advance(self, manager_factory):
        with pytest.raises(ValueError, match="Invalid idle_advance"):
            manager_factory(idle_advance="jump")


class TestWatermarkManagerSourcePartitions:
    """
    Watermarks of the partitions of regular topics.
    """

    def test_no_watermark_before_data(self, manager_factory):
        manager = manager_factory()
        manager.on_assign("in", 0)
        assert advanced(manager) == {}
        assert manager.get_watermark("in", 0) is None

    def test_watermark_is_max_timestamp(self, manager_factory):
        manager = manager_factory()
        manager.on_assign("in", 0)
        manager.store("in", 0, timestamp=100, default=True)
        manager.store("in", 0, timestamp=300, default=True)
        manager.store("in", 0, timestamp=200, default=True)
        assert advanced(manager) == {("in", 0): 300}
        assert manager.get_watermark("in", 0) == 300

    def test_watermark_is_returned_only_when_advanced(self, manager_factory):
        manager = manager_factory()
        manager.on_assign("in", 0)
        manager.store("in", 0, timestamp=100, default=True)
        assert advanced(manager) == {("in", 0): 100}
        assert advanced(manager) == {}
        manager.store("in", 0, timestamp=50, default=True)
        assert advanced(manager) == {}
        manager.store("in", 0, timestamp=150, default=True)
        assert advanced(manager) == {("in", 0): 150}

    def test_negative_timestamp_raises(self, manager_factory):
        manager = manager_factory()
        with pytest.raises(ValueError, match="cannot be negative"):
            manager.store("in", 0, timestamp=-1, default=True)

    def test_partitions_are_independent(self, manager_factory):
        """
        A partition that never receives data must not hold back the others.
        """
        manager = manager_factory()
        manager.on_assign("in", 0)
        manager.on_assign("in", 1)
        manager.on_assign("in", 2)
        manager.store("in", 0, timestamp=100, default=True)
        manager.store("in", 1, timestamp=500, default=True)
        assert advanced(manager) == {("in", 0): 100, ("in", 1): 500}
        assert manager.get_watermark("in", 2) is None

    def test_topics_are_independent_by_default(self, manager_factory):
        manager = manager_factory()
        manager.on_assign("fast", 0)
        manager.on_assign("slow", 0)
        manager.store("fast", 0, timestamp=1000, default=True)
        manager.store("slow", 0, timestamp=10, default=True)
        assert advanced(manager) == {("fast", 0): 1000, ("slow", 0): 10}

    def test_custom_timestamp_overrides_default(self, manager_factory):
        manager = manager_factory()
        manager.on_assign("in", 0)
        # The Kafka timestamp is stored first, then `set_timestamp()` sets a lower one
        manager.store("in", 0, timestamp=1000, default=True)
        manager.store("in", 0, timestamp=100, default=False)
        assert advanced(manager) == {("in", 0): 100}

    def test_default_timestamp_does_not_override_custom(self, manager_factory):
        manager = manager_factory()
        manager.on_assign("in", 0)
        manager.store("in", 0, timestamp=100, default=False)
        manager.store("in", 0, timestamp=1000, default=True)
        manager.store("in", 0, timestamp=150, default=False)
        assert advanced(manager) == {("in", 0): 150}

    def test_on_revoke_drops_the_partition(self, manager_factory):
        manager = manager_factory()
        manager.on_assign("in", 0)
        manager.store("in", 0, timestamp=100, default=True)
        assert advanced(manager) == {("in", 0): 100}
        manager.on_revoke("in", 0)
        assert manager.partitions == []
        assert manager.get_watermark("in", 0) is None
        # The watermark starts from scratch when the partition is assigned again
        manager.on_assign("in", 0)
        assert advanced(manager) == {}

    def test_on_revoke_unknown_partition(self, manager_factory):
        manager = manager_factory()
        manager.on_revoke("in", 0)

    def test_reset_keeps_assignment_and_forgets_watermarks(self, manager_factory):
        """
        After the processing is rewound, the watermark must be derived again
        from the records that are processed one more time.
        """
        manager = manager_factory()
        manager.on_assign("in", 0)
        manager.on_assign("in", 1)
        manager.store("in", 0, timestamp=500, default=True)
        assert advanced(manager) == {("in", 0): 500}

        manager.reset()
        assert sorted(manager.partitions) == [("in", 0), ("in", 1)]
        assert manager.get_watermark("in", 0) is None
        assert advanced(manager) == {}
        # The records are processed again from the earlier position
        manager.store("in", 0, timestamp=100, default=True)
        assert advanced(manager) == {("in", 0): 100}

    def test_due_respects_interval(self, manager_factory, clock):
        manager = manager_factory(interval=1.0)
        assert manager.due()
        manager.advance()
        assert not manager.due()
        clock.advance(0.5)
        assert not manager.due()
        clock.advance(0.5)
        assert manager.due()


class TestWatermarkManagerTopicGroups:
    """
    Watermarks of the topics processed together (e.g. concatenated or joined).
    """

    def test_group_watermark_is_min_of_same_partition_number(self, manager_factory):
        manager = manager_factory()
        manager.configure(topic_groups=[["a", "b"]])
        for topic in ("a", "b"):
            for partition in (0, 1):
                manager.on_assign(topic, partition)
        manager.store("a", 0, timestamp=100, default=True)
        manager.store("b", 0, timestamp=50, default=True)
        manager.store("a", 1, timestamp=900, default=True)
        manager.store("b", 1, timestamp=800, default=True)
        assert advanced(manager) == {
            ("a", 0): 50,
            ("b", 0): 50,
            ("a", 1): 800,
            ("b", 1): 800,
        }

    def test_group_waits_for_every_topic(self, manager_factory):
        manager = manager_factory()
        manager.configure(topic_groups=[["a", "b"]])
        manager.on_assign("a", 0)
        manager.on_assign("b", 0)
        manager.store("a", 0, timestamp=100, default=True)
        assert advanced(manager) == {}
        manager.store("b", 0, timestamp=70, default=True)
        assert advanced(manager) == {("a", 0): 70, ("b", 0): 70}

    def test_idle_topic_is_excluded_from_group(self, manager_factory, clock):
        manager = manager_factory(idle_timeout=30, idle_advance="hold")
        manager.configure(topic_groups=[["a", "b"]])
        manager.on_assign("a", 0)
        manager.on_assign("b", 0)
        manager.store("a", 0, timestamp=100, default=True)
        # "b" has nothing to read, but the timeout has not passed yet
        manager.set_idle_since("b", 0, clock())
        assert advanced(manager) == {}
        clock.advance(30)
        assert advanced(manager) == {("a", 0): 100, ("b", 0): 100}


class TestWatermarkManagerIdleness:
    def test_partition_with_unread_data_is_never_idle(self, manager_factory, clock):
        """
        A partition waiting for its turn delivers nothing for a while,
        but it is not idle because it has data to read.
        """
        manager = manager_factory(idle_timeout=30, idle_advance="hold")
        manager.configure(topic_groups=[["a", "b"]])
        manager.on_assign("a", 0)
        manager.on_assign("b", 0)
        manager.store("a", 0, timestamp=100, default=True)
        for _ in range(10):
            clock.advance(60)
            # The consumer reports "b" has unread messages
            manager.set_idle_since("b", 0, None)
            assert advanced(manager) == {}

    def test_hold_keeps_watermark_when_all_idle(self, manager_factory, clock):
        manager = manager_factory(idle_timeout=30, idle_advance="hold")
        manager.on_assign("in", 0)
        manager.store("in", 0, timestamp=100, default=True)
        assert advanced(manager) == {("in", 0): 100}
        manager.set_idle_since("in", 0, clock())
        clock.advance(3600)
        assert advanced(manager) == {}
        assert manager.get_watermark("in", 0) == 100

    def test_tick_advances_watermark_with_wall_clock(self, manager_factory, clock):
        manager = manager_factory(idle_timeout=30, idle_advance="tick")
        manager.on_assign("in", 0)
        manager.store("in", 0, timestamp=100_000, default=True)
        assert advanced(manager) == {("in", 0): 100_000}

        manager.set_idle_since("in", 0, clock())
        clock.advance(29)
        # Not idle yet
        assert advanced(manager) == {}
        clock.advance(1)
        # Idle from now on, the tick starts from the current watermark
        assert advanced(manager) == {}
        clock.advance(10)
        assert advanced(manager) == {("in", 0): 110_000}
        clock.advance(5)
        assert advanced(manager) == {("in", 0): 115_000}

    def test_tick_does_not_start_without_data(self, manager_factory, clock):
        manager = manager_factory(idle_timeout=30, idle_advance="tick")
        manager.on_assign("in", 0)
        manager.set_idle_since("in", 0, clock())
        clock.advance(3600)
        assert advanced(manager) == {}

    def test_tick_stops_when_data_arrives(self, manager_factory, clock):
        manager = manager_factory(idle_timeout=30, idle_advance="tick")
        manager.on_assign("in", 0)
        manager.store("in", 0, timestamp=100_000, default=True)
        manager.set_idle_since("in", 0, clock())
        clock.advance(30)
        manager.advance()
        clock.advance(10)
        assert advanced(manager) == {("in", 0): 110_000}

        # New data arrives with the older timestamp: the watermark never goes back
        manager.set_idle_since("in", 0, None)
        manager.store("in", 0, timestamp=105_000, default=True)
        clock.advance(10)
        assert advanced(manager) == {}
        assert manager.get_watermark("in", 0) == 110_000
        # And it follows the data again when it gets ahead
        manager.store("in", 0, timestamp=120_000, default=True)
        assert advanced(manager) == {("in", 0): 120_000}

    def test_all_idle_uses_highest_timestamp(self, manager_factory, clock):
        """
        Idle inputs don't hold the watermark back,
        so the result must not depend on the order they become idle.
        """
        manager = manager_factory(idle_timeout=30, idle_advance="hold")
        manager.configure(topic_groups=[["a", "b"]])
        manager.on_assign("a", 0)
        manager.on_assign("b", 0)
        manager.store("a", 0, timestamp=140, default=True)
        manager.store("b", 0, timestamp=150, default=True)
        assert advanced(manager) == {("a", 0): 140, ("b", 0): 140}
        manager.set_idle_since("a", 0, clock())
        manager.set_idle_since("b", 0, clock())
        clock.advance(30)
        assert advanced(manager) == {("a", 0): 150, ("b", 0): 150}


class TestWatermarkManagerRepartition:
    """
    Watermarks of the partitions of repartition topics.
    """

    @pytest.fixture()
    def manager(self, manager_factory) -> WatermarkManager:
        manager = manager_factory(idle_advance="hold")
        manager.configure(
            repartitions=[(fake_topic("repartition", 2), [fake_topic("in", 2)])]
        )
        manager.on_assign("repartition", 0)
        return manager

    def test_unknown_until_all_sources_reported(self, manager):
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 1000))
        assert advanced(manager) == {}
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 400))
        assert advanced(manager) == {("repartition", 0): 400}

    def test_watermark_is_min_of_sources(self, manager):
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 1000))
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 400))
        assert advanced(manager) == {("repartition", 0): 400}
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 1100))
        assert advanced(manager) == {("repartition", 0): 1000}

    def test_record_timestamps_do_not_move_watermark(self, manager):
        """
        The records of one upstream partition can be far ahead of the records
        another upstream partition is yet to send.
        """
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 100))
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 100))
        assert advanced(manager) == {("repartition", 0): 100}
        manager.store("repartition", 0, timestamp=999_999, default=True)
        assert advanced(manager) == {}
        assert manager.get_watermark("repartition", 0) == 100

    def test_source_marker_does_not_go_back(self, manager):
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 1000))
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 400))
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 300))
        assert advanced(manager) == {("repartition", 0): 400}

    def test_idle_source_is_excluded(self, manager):
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 1000))
        manager.receive("repartition", 0, WatermarkMarker("in", 1, None, idle=True))
        assert advanced(manager) == {("repartition", 0): 1000}

    def test_idle_source_becomes_active_again(self, manager):
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 1000))
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 400, idle=True))
        assert advanced(manager) == {("repartition", 0): 1000}
        # The source is back with older data: the watermark stays where it is
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 500))
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 2000))
        assert advanced(manager) == {}
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 1500))
        assert advanced(manager) == {("repartition", 0): 1500}

    def test_all_sources_idle(self, manager_factory, clock):
        manager = manager_factory(idle_advance="tick")
        manager.configure(
            repartitions=[(fake_topic("repartition", 1), [fake_topic("in", 2)])]
        )
        manager.on_assign("repartition", 0)
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 14_000))
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 15_000))
        assert advanced(manager) == {("repartition", 0): 14_000}
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 14_000, idle=True))
        assert advanced(manager) == {("repartition", 0): 15_000}
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 15_000, idle=True))
        assert advanced(manager) == {}
        clock.advance(5)
        assert advanced(manager) == {("repartition", 0): 20_000}

    def test_unexpected_source_is_ignored(self, manager):
        manager.receive("repartition", 0, WatermarkMarker("other", 0, 1))
        manager.receive("repartition", 0, WatermarkMarker("in", 7, 1))
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 1000))
        assert advanced(manager) == {}

    def test_set_timestamp_after_group_by_uses_local_timestamps(self, manager):
        manager.receive("repartition", 0, WatermarkMarker("in", 0, 1000))
        manager.receive("repartition", 0, WatermarkMarker("in", 1, 1000))
        manager.store("repartition", 0, timestamp=50, default=False)
        assert advanced(manager) == {("repartition", 0): 50}
        manager.store("repartition", 0, timestamp=70, default=False)
        assert advanced(manager) == {("repartition", 0): 70}


class TestWatermarkManagerProduceMarkers:
    @pytest.fixture()
    def manager(self, manager_factory) -> WatermarkManager:
        manager = manager_factory(idle_timeout=30, marker_keepalive=5)
        manager.configure(
            repartitions=[(fake_topic("repartition", 3), [fake_topic("in", 2)])]
        )
        manager.on_assign("in", 0)
        manager.on_assign("in", 1)
        return manager

    @staticmethod
    def produced(producer) -> list[tuple[str, int, WatermarkMarker]]:
        result = []
        for call in producer.produce.call_args_list:
            kwargs = call.kwargs
            assert is_watermark_marker(kwargs["headers"])
            result.append(
                (
                    kwargs["topic"],
                    kwargs["partition"],
                    WatermarkMarker.loads(kwargs["value"]),
                )
            )
        producer.produce.reset_mock()
        return result

    def test_nothing_produced_without_repartitions(self, manager_factory, producer):
        manager = manager_factory()
        manager.on_assign("in", 0)
        manager.store("in", 0, timestamp=100, default=True)
        assert not manager.produce_markers()
        assert not producer.produce.called

    def test_nothing_produced_for_unknown_partitions(self, manager, producer):
        assert not manager.produce_markers()
        assert not producer.produce.called

    def test_marker_is_produced_to_every_partition(self, manager, producer):
        manager.store("in", 0, timestamp=100, default=True)
        assert manager.produce_markers()
        marker = WatermarkMarker("in", 0, 100)
        assert self.produced(producer) == [
            ("repartition", 0, marker),
            ("repartition", 1, marker),
            ("repartition", 2, marker),
        ]

    def test_unchanged_marker_is_repeated_on_keepalive(self, manager, producer, clock):
        manager.store("in", 0, timestamp=100, default=True)
        assert manager.produce_markers()
        self.produced(producer)

        clock.advance(4)
        assert not manager.produce_markers()
        clock.advance(1)
        assert manager.produce_markers()
        assert len(self.produced(producer)) == 3

    def test_changed_marker_is_produced_immediately(self, manager, producer):
        manager.store("in", 0, timestamp=100, default=True)
        manager.produce_markers()
        self.produced(producer)
        manager.store("in", 0, timestamp=200, default=True)
        assert manager.produce_markers()
        assert {m for _, _, m in self.produced(producer)} == {
            WatermarkMarker("in", 0, 200)
        }

    def test_idle_marker(self, manager, producer, clock):
        manager.store("in", 0, timestamp=100, default=True)
        manager.set_idle_since("in", 0, clock())
        manager.set_idle_since("in", 1, clock())
        manager.produce_markers()
        assert {m for _, _, m in self.produced(producer)} == {
            WatermarkMarker("in", 0, 100)
        }

        clock.advance(30)
        assert manager.produce_markers()
        assert {m for _, _, m in self.produced(producer)} == {
            WatermarkMarker("in", 0, 100, idle=True),
            # The partition without data is reported too, so it holds nobody back
            WatermarkMarker("in", 1, None, idle=True),
        }

    def test_revoked_partition_produces_nothing(self, manager, producer):
        manager.store("in", 0, timestamp=100, default=True)
        manager.on_revoke("in", 0)
        assert not manager.produce_markers()


class TestRepartitionBeforeWindowScenario:
    """
    The scenario the watermarks exist for.

    One replica reads two partitions in long runs, repartitions the records,
    and counts them in 5-minute tumbling windows.
    A run from one partition covers two full windows before the consumer
    switches to the other partition.
    """

    WINDOW = 5
    STREAM_A = [0, 2, 4, 6, 8, 10, 12, 14]
    STREAM_B = [1, 3, 5, 7, 9, 11, 13, 15]

    class Pipeline:
        def __init__(self, clock: FakeClock, idle_advance: str = "tick"):
            self.clock = clock
            # The log of the single partition of the repartition topic
            self.log: list = []
            self.read_position = 0

            producer = MagicMock(spec_set=InternalProducer)
            producer.produce.side_effect = lambda **kw: self.log.append(
                WatermarkMarker.loads(kw["value"])
            )
            topology = dict(
                repartitions=[(fake_topic("repartition", 1), [fake_topic("in", 2)])]
            )
            self.upstream = WatermarkManager(
                producer=producer,
                clock=clock,
                idle_timeout=30,
                idle_advance=idle_advance,
            )
            self.upstream.configure(**topology)
            self.upstream.on_assign("in", 0)
            self.upstream.on_assign("in", 1)

            self.downstream = WatermarkManager(
                producer=MagicMock(spec_set=InternalProducer),
                clock=clock,
                idle_advance=idle_advance,
            )
            self.downstream.configure(**topology)
            self.downstream.on_assign("repartition", 0)

            self.windows: dict[int, int] = {}
            self.closed: dict[int, int] = {}
            self.late: list[int] = []
            self.watermark: Optional[int] = None

        def upstream_read(self, partition: int, timestamp: int):
            self.upstream.store("in", partition, timestamp=timestamp, default=True)
            self.log.append(timestamp)

        def upstream_timer(self):
            self.clock.advance(1)
            self.upstream.advance()
            self.upstream.produce_markers()

        def downstream_drain(self):
            while self.read_position < len(self.log):
                entry = self.log[self.read_position]
                self.read_position += 1
                if isinstance(entry, WatermarkMarker):
                    self.downstream.receive("repartition", 0, entry)
                    self.downstream_timer()
                else:
                    start = entry - entry % TestRepartitionBeforeWindowScenario.WINDOW
                    if start in self.closed:
                        self.late.append(entry)
                    else:
                        self.windows[start] = self.windows.get(start, 0) + 1

        def downstream_timer(self):
            for _, _, watermark in self.downstream.advance():
                self.watermark = watermark
                window = TestRepartitionBeforeWindowScenario.WINDOW
                for start in sorted(self.windows):
                    if start + window <= watermark:
                        self.closed[start] = self.windows.pop(start)

    def test_windows_are_complete(self, clock):
        pipeline = self.Pipeline(clock)
        a, b = self.STREAM_A, self.STREAM_B

        # A run of six records from in[0]: 12:00 - 12:10, two full windows
        for timestamp in a[:3]:
            pipeline.upstream_read(0, timestamp)
        pipeline.upstream_timer()
        pipeline.downstream_drain()
        for timestamp in a[3:6]:
            pipeline.upstream_read(0, timestamp)
        pipeline.upstream_timer()
        pipeline.downstream_drain()

        # The downstream task has read the records up to 12:10,
        # but nothing is known about in[1] yet. No window can close.
        assert pipeline.watermark is None
        assert pipeline.closed == {}

        # Only now the consumer switches to in[1]
        for timestamp in b[:3]:
            pipeline.upstream_read(1, timestamp)
        pipeline.upstream_timer()
        pipeline.downstream_drain()
        assert pipeline.watermark == 5
        assert pipeline.closed == {0: 5}

        for timestamp in b[3:6]:
            pipeline.upstream_read(1, timestamp)
        pipeline.upstream_timer()
        pipeline.downstream_drain()
        assert pipeline.watermark == 10
        assert pipeline.closed == {0: 5, 5: 5}

        # The rest of both partitions
        for timestamp in a[6:]:
            pipeline.upstream_read(0, timestamp)
        pipeline.upstream_timer()
        pipeline.downstream_drain()
        for timestamp in b[6:]:
            pipeline.upstream_read(1, timestamp)
        pipeline.upstream_timer()
        pipeline.downstream_drain()
        assert pipeline.watermark == 14
        assert pipeline.closed == {0: 5, 5: 5}
        assert pipeline.late == []

        # Both input partitions are read to the end and become idle
        pipeline.upstream.set_idle_since("in", 0, clock())
        pipeline.upstream.set_idle_since("in", 1, clock())
        clock.advance(30)
        pipeline.upstream_timer()
        pipeline.downstream_drain()
        assert pipeline.closed == {0: 5, 5: 5, 10: 5}

        # The last window is closed by the wall clock
        clock.advance(1)
        pipeline.downstream_timer()
        assert pipeline.closed == {0: 5, 5: 5, 10: 5, 15: 1}
        assert pipeline.late == []
        assert sum(pipeline.closed.values()) == len(a) + len(b)

    def test_unread_partition_is_not_idle_during_long_run(self, clock):
        """
        The run from in[0] takes longer than the idle timeout.
        in[1] has unread data all this time, so it must not be reported as idle.
        """
        pipeline = self.Pipeline(clock)
        for timestamp in self.STREAM_A[:6]:
            pipeline.upstream_read(0, timestamp)
            # The consumer reports that in[1] has unread messages
            pipeline.upstream.set_idle_since("in", 1, None)
            clock.advance(20)
            pipeline.upstream_timer()
            pipeline.downstream_drain()

        assert pipeline.watermark is None
        assert pipeline.closed == {}
        assert not any(
            isinstance(entry, WatermarkMarker) and entry.partition == 1
            for entry in pipeline.log
        )
