"""
End-to-end tests of the watermarks: how the windows are closed
when the data comes from multiple partitions, repartitions, or stops coming.
"""

import time
import uuid
from collections import Counter

import pytest

from quixstreams.models import TopicConfig
from quixstreams.models.watermarks import WatermarkMarker
from quixstreams.sinks.base import SinkBackpressureError, SinkBatch
from tests.utils import DummySink

WINDOW_MS = 1000
# Use timestamps far in the past to make sure the windows are closed by the event time
# and not by the wall clock.
BASE_TIMESTAMP_MS = 1_700_000_000_000


def _produce(app, topic, partition: int, timestamps: list[int], value: dict):
    with app.get_producer() as producer:
        for timestamp_ms in timestamps:
            msg = topic.serialize(
                key=f"key-{partition}", value=value, timestamp_ms=timestamp_ms
            )
            producer.produce(
                topic.name,
                key=msg.key,
                value=msg.value,
                timestamp=timestamp_ms,
                partition=partition,
            )


def _expected_windows(*timestamps: list[int]) -> dict[int, int]:
    counter: Counter = Counter()
    for partition_timestamps in timestamps:
        for timestamp_ms in partition_timestamps:
            counter[timestamp_ms - timestamp_ms % WINDOW_MS] += 1
    return dict(counter)


class TestAppWatermarks:
    @pytest.mark.parametrize("processing_guarantee", ["at-least-once", "exactly-once"])
    def test_repartition_before_window(self, app_factory, processing_guarantee):
        """
        Two partitions carry one stream each.
        All records are produced upfront, so the application reads a long run
        from one partition before it gets to the other one, and each run covers
        many windows.

        The records are repartitioned to the same key and counted in tumbling windows.
        Every window must contain the records of both streams.
        """
        app = app_factory(
            auto_offset_reset="earliest",
            processing_guarantee=processing_guarantee,
            commit_interval=1.0,
            watermarking_interval=0.2,
            watermarking_idle_timeout=2.0,
        )
        topic_in = app.topic(
            str(uuid.uuid4()),
            value_deserializer="json",
            value_serializer="json",
            config=TopicConfig(num_partitions=2, replication_factor=1),
        )

        # 400 records per stream, 50ms apart: 20 seconds and 20 windows each
        stream_a = [BASE_TIMESTAMP_MS + i * 50 for i in range(400)]
        stream_b = [BASE_TIMESTAMP_MS + i * 50 + 25 for i in range(400)]
        _produce(app, topic_in, partition=0, timestamps=stream_a, value={"line": "x"})
        _produce(app, topic_in, partition=1, timestamps=stream_b, value={"line": "x"})

        sdf = app.dataframe(topic=topic_in)
        sdf = sdf.group_by("line")
        sdf = sdf.tumbling_window(duration_ms=WINDOW_MS).count().final()

        results = app.run(sdf, timeout=10.0, collect=True)

        windows = {result["start"]: result["value"] for result in results}
        # Each window is emitted once
        assert len(results) == len(windows)
        # All windows are closed, including the last one, and none of them
        # misses the records of the partition that was read later.
        assert windows == _expected_windows(stream_a, stream_b)
        assert sum(windows.values()) == len(stream_a) + len(stream_b)

    def test_empty_partition_does_not_block(self, app_factory):
        """
        Only one of two partitions receives data.
        The windows of this partition must close anyway.
        """
        app = app_factory(
            auto_offset_reset="earliest",
            commit_interval=1.0,
            watermarking_interval=0.2,
            watermarking_idle_timeout=2.0,
            # The last window stays open with "hold"
            watermarking_idle_advance="hold",
        )
        topic_in = app.topic(
            str(uuid.uuid4()),
            value_deserializer="json",
            value_serializer="json",
            config=TopicConfig(num_partitions=2, replication_factor=1),
        )
        timestamps = [BASE_TIMESTAMP_MS + i * 100 for i in range(50)]
        _produce(app, topic_in, partition=0, timestamps=timestamps, value={"a": 1})

        sdf = app.dataframe(topic=topic_in)
        sdf = sdf.tumbling_window(duration_ms=WINDOW_MS).count().final()

        results = app.run(sdf, timeout=6.0, collect=True)

        windows = {result["start"]: result["value"] for result in results}
        expected = _expected_windows(timestamps)
        # The last window is still open: nothing moved the event time past its end
        expected.pop(max(expected))
        assert windows == expected

    def test_last_window_closes_when_data_stops(self, app_factory):
        """
        With `watermarking_idle_advance="tick"` the watermark follows the wall clock
        when all partitions are read to the end, and the last window gets closed.
        """
        app = app_factory(
            auto_offset_reset="earliest",
            commit_interval=1.0,
            watermarking_interval=0.2,
            watermarking_idle_timeout=2.0,
            watermarking_idle_advance="tick",
        )
        topic_in = app.topic(
            str(uuid.uuid4()),
            value_deserializer="json",
            value_serializer="json",
            config=TopicConfig(num_partitions=2, replication_factor=1),
        )
        timestamps = [BASE_TIMESTAMP_MS + i * 100 for i in range(50)]
        _produce(app, topic_in, partition=0, timestamps=timestamps, value={"a": 1})

        sdf = app.dataframe(topic=topic_in)
        sdf = sdf.tumbling_window(duration_ms=WINDOW_MS).count().final()

        results = app.run(sdf, timeout=8.0, collect=True)

        windows = {result["start"]: result["value"] for result in results}
        assert windows == _expected_windows(timestamps)

    def test_window_waits_for_slow_upstream_partition(self, app_factory):
        """
        The repartition topic already holds a long run of records of one upstream
        partition, far ahead in time of anything the other upstream partition has sent.
        The records of the other partition follow later.

        The windows must stay open until the other partition reports its watermark,
        no matter how far ahead the timestamps in the repartition topic are.

        The log of the repartition topic is written by hand here to get
        exactly this order of records and watermarks.
        """
        app = app_factory(
            auto_offset_reset="earliest",
            commit_interval=1.0,
            watermarking_interval=0.05,
            # The input topic stays empty in this test, and its partitions
            # must not report themselves idle.
            watermarking_idle_timeout=3600,
        )
        topic_in = app.topic(
            str(uuid.uuid4()),
            value_deserializer="json",
            value_serializer="json",
            config=TopicConfig(num_partitions=2, replication_factor=1),
        )

        def slow_down(_):
            # Give the watermark timer enough time to fire many times
            # while the first run is being processed.
            time.sleep(0.002)

        sdf = app.dataframe(topic=topic_in)
        sdf = sdf.group_by("line")
        sdf = sdf.update(slow_down)
        sdf = sdf.tumbling_window(duration_ms=WINDOW_MS).count().final()

        repartition_topic, _ = app._dataframe_registry.repartitions[0]  # noqa: SLF001

        # 200 records per stream, 50ms apart: 10 seconds and 10 windows each
        stream_a = [BASE_TIMESTAMP_MS + i * 50 for i in range(200)]
        stream_b = [BASE_TIMESTAMP_MS + i * 50 + 25 for i in range(200)]

        def produce_records(producer, timestamps: list[int]):
            for timestamp_ms in timestamps:
                msg = repartition_topic.serialize(
                    key="x", value={"line": "x"}, timestamp_ms=timestamp_ms
                )
                producer.produce(
                    repartition_topic.name,
                    key=msg.key,
                    value=msg.value,
                    timestamp=timestamp_ms,
                    partition=0,
                )

        def produce_marker(producer, marker: WatermarkMarker):
            producer.produce(
                repartition_topic.name,
                value=marker.dumps(),
                headers=marker.headers,
                partition=0,
            )

        with app.get_producer() as producer:
            # The whole run of the first upstream partition and its watermark
            produce_records(producer, stream_a)
            produce_marker(producer, WatermarkMarker(topic_in.name, 0, stream_a[-1]))
            # Only then the records of the second upstream partition and its watermark
            produce_records(producer, stream_b)
            produce_marker(producer, WatermarkMarker(topic_in.name, 1, stream_b[-1]))
            # Both upstream partitions have nothing more to send
            for partition, timestamps in enumerate((stream_a, stream_b)):
                produce_marker(
                    producer,
                    WatermarkMarker(
                        topic_in.name, partition, timestamps[-1], idle=True
                    ),
                )

        results = app.run(sdf, timeout=8.0, collect=True)

        windows = {result["start"]: result["value"] for result in results}
        assert len(results) == len(windows)
        assert windows == _expected_windows(stream_a, stream_b)

    def test_sink_backpressure_does_not_lose_windows(self, app_factory):
        """
        When a sink is backpressured, the processing is rewound to the last
        committed checkpoint, and the windows are restored to their previous state.

        The watermark must be derived again from the records processed one more time,
        so the windows are closed again with the same results.
        """

        class _BackpressureSink(DummySink):
            _backpressured = False

            def write(self, batch: SinkBatch):
                # Backpressure the sink once to rewind the processing
                if not self._backpressured:
                    self._backpressured = True
                    raise SinkBackpressureError(retry_after=1)
                return super().write(batch=batch)

        app = app_factory(
            auto_offset_reset="earliest",
            commit_interval=1.0,
            watermarking_interval=0.2,
            watermarking_idle_timeout=2.0,
            # Only the data must move the watermark in this test
            watermarking_idle_advance="hold",
        )
        topic_in = app.topic(
            str(uuid.uuid4()),
            value_deserializer="json",
            value_serializer="json",
            config=TopicConfig(num_partitions=1, replication_factor=1),
        )
        timestamps = [BASE_TIMESTAMP_MS + i * 100 for i in range(50)]
        _produce(app, topic_in, partition=0, timestamps=timestamps, value={"a": 1})

        sink = _BackpressureSink()
        sdf = app.dataframe(topic=topic_in)
        sdf = sdf.tumbling_window(duration_ms=WINDOW_MS).count().final()
        sdf.sink(sink)

        app.run(timeout=8.0)

        windows = {item.value["start"]: item.value["value"] for item in sink.results}
        expected = _expected_windows(timestamps)
        # The last window stays open with "hold"
        expected.pop(max(expected))
        assert len(sink.results) == len(windows)
        assert windows == expected
