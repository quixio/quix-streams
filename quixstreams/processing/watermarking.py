import logging
from time import monotonic
from typing import Callable, Iterable, Literal, Optional, Union

from quixstreams.internal_producer import InternalProducer
from quixstreams.models import Topic
from quixstreams.models.watermarks import WatermarkMarker
from quixstreams.utils.format import format_timestamp

logger = logging.getLogger(__name__)

__all__ = ("WatermarkManager", "WatermarkMarker", "IdleAdvance")

IdleAdvance = Literal["hold", "tick"]

_TP = tuple[str, int]


class _SourceInput:
    """
    Watermark of a partition of a regular topic.

    The watermark is the highest event timestamp read from the partition so far.
    The partition is idle when it has had nothing left to read for the idle timeout.
    """

    __slots__ = ("_timestamp", "_custom", "idle_since")

    def __init__(self):
        self._timestamp: Optional[int] = None
        # `True` when the timestamps are set via `StreamingDataFrame.set_timestamp()`
        self._custom = False
        # Monotonic time since which the partition has had nothing to read
        self.idle_since: Optional[float] = None

    def store(self, timestamp: int, default: bool):
        if default and self._custom:
            # The timestamps assigned via `set_timestamp()` always win over
            # the Kafka message timestamps.
            return
        if not default and not self._custom:
            # The first custom timestamp replaces the default one even if it is lower:
            # it is the event time the downstream operators actually work with.
            self._custom = True
            self._timestamp = timestamp
        elif self._timestamp is None or timestamp > self._timestamp:
            self._timestamp = timestamp

    def receive(self, marker: WatermarkMarker):
        # Regular topics carry no markers
        pass

    def timestamp(self) -> Optional[int]:
        return self._timestamp

    def idle(self, now: float, idle_timeout: float) -> bool:
        return self.idle_since is not None and now - self.idle_since >= idle_timeout


class _RepartitionInput:
    """
    Watermark of a partition of a repartition topic.

    Every upstream partition writes its watermark into this partition as a marker.
    The watermark is the minimum over the latest markers of all upstream partitions
    that are not idle, and it is unknown until each of them has reported.

    Timestamps of the data records are ignored on purpose: the records of one
    upstream partition can be far ahead of the records another upstream partition
    is yet to send.
    """

    __slots__ = ("_expected", "_sources", "_local")

    def __init__(self, sources: Iterable[_TP]):
        self._expected = frozenset(sources)
        # (topic, partition) -> [timestamp, idle]
        self._sources: dict[_TP, list] = {}
        # Set when the timestamps are re-assigned after the repartition
        # via `StreamingDataFrame.set_timestamp()`
        self._local: Optional[_SourceInput] = None

    @property
    def idle_since(self) -> Optional[float]:
        return self._local.idle_since if self._local is not None else None

    @idle_since.setter
    def idle_since(self, value: Optional[float]):
        if self._local is not None:
            self._local.idle_since = value

    def store(self, timestamp: int, default: bool):
        if default:
            return
        if self._local is None:
            logger.warning(
                "The timestamps are re-assigned with `set_timestamp()` after "
                "`group_by()`. The watermarks of the upstream partitions do not "
                "describe these timestamps, so the windows will close based on "
                "the timestamps observed in the repartition topic, and records "
                "of slower upstream partitions may be treated as late. "
                "Call `set_timestamp()` before `group_by()` to avoid it."
            )
            self._local = _SourceInput()
        self._local.store(timestamp=timestamp, default=False)

    def receive(self, marker: WatermarkMarker):
        source = (marker.topic, marker.partition)
        if source not in self._expected:
            logger.debug(f"Ignore a watermark from an unexpected source {source}")
            return
        state = self._sources.get(source)
        if state is None:
            self._sources[source] = [marker.timestamp, marker.idle]
            return
        if marker.timestamp is not None and (
            state[0] is None or marker.timestamp > state[0]
        ):
            state[0] = marker.timestamp
        state[1] = marker.idle

    def timestamp(self) -> Optional[int]:
        if self._local is not None:
            return self._local.timestamp()
        if len(self._sources) < len(self._expected):
            # Some upstream partitions have not reported yet
            return None

        active = [ts for ts, idle in self._sources.values() if not idle]
        if active:
            return None if None in active else min(active)
        # Every upstream partition is idle and none of them holds the watermark back
        known = [ts for ts, _ in self._sources.values() if ts is not None]
        return max(known) if known else None

    def idle(self, now: float, idle_timeout: float) -> bool:
        if self._local is not None:
            return self._local.idle(now, idle_timeout)
        return len(self._sources) == len(self._expected) and all(
            idle for _, idle in self._sources.values()
        )


_Input = Union[_SourceInput, _RepartitionInput]


class _Task:
    """
    Watermark of one partition number of a group of co-partitioned topics.
    """

    __slots__ = ("timestamp", "dispatched", "all_idle_since", "tick_base")

    def __init__(self):
        self.timestamp: Optional[int] = None
        self.dispatched: Optional[int] = None
        self.all_idle_since: Optional[float] = None
        self.tick_base: int = 0


class WatermarkManager:
    def __init__(
        self,
        producer: InternalProducer,
        interval: float = 1.0,
        idle_timeout: float = 30.0,
        idle_advance: IdleAdvance = "tick",
        marker_keepalive: float = 5.0,
        clock: Callable[[], float] = monotonic,
    ):
        """
        Tracks watermarks of the assigned topic partitions.

        How it works:

        - Each assigned partition has its own watermark.
          For a regular topic it is the highest event timestamp read from the partition.
          For a repartition topic it is the minimum over the watermarks of the upstream
          partitions, which they write into the repartition topic as markers.
        - Partitions with the same number of the topics processed together
          (e.g. concatenated or joined) form a task, and the watermark of the task
          is the minimum over its partitions that are not idle.
        - On a timer, the advanced watermarks of the tasks are returned
          to be passed through the StreamingDataFrames (see `advance()`), and
          the watermarks of the partitions are written to the repartition topics
          downstream (see `produce_markers()`).

        The watermark never depends on the partitions processed by other tasks,
        and it is never ahead of the data the task has read.

        :param producer: producer to write the markers with.
            It must be the same producer the application uses to produce the data to
            keep the markers ordered with the data in the repartition topics.
        :param interval: how often the watermarks are re-evaluated, in seconds.
        :param idle_timeout: for how long a partition must have nothing to read
            to be considered idle, in seconds.
        :param idle_advance: what to do when all inputs of the task are idle.
            "hold" - keep the watermark where it is until new data arrives.
            "tick" - advance the watermark with the wall-clock time.
        :param marker_keepalive: how often to repeat unchanged markers, in seconds.
            The repeated markers let the restarted downstream tasks to restore
            their watermarks.
        :param clock: a monotonic clock function, used for testing.
        """
        if idle_advance not in ("hold", "tick"):
            raise ValueError(
                f'Invalid idle_advance "{idle_advance}", expected "hold" or "tick"'
            )
        self._producer = producer
        self._interval = interval
        self._idle_timeout = idle_timeout
        self._idle_advance = idle_advance
        self._marker_keepalive = marker_keepalive
        self._clock = clock
        self._last_advanced: Optional[float] = None

        self._inputs: dict[_TP, _Input] = {}
        self._tasks: dict[tuple[str, int], _Task] = {}
        # topic name -> name of the group of co-partitioned topics
        self._topic_groups: dict[str, str] = {}
        # repartition topic name -> upstream partitions expected to send markers
        self._repartition_sources: dict[str, list[_TP]] = {}
        # upstream topic name -> repartition topics to write the markers to
        self._repartition_targets: dict[str, list[Topic]] = {}
        # (topic, partition) -> (timestamp, idle, monotonic time) of the last marker
        self._produced: dict[_TP, tuple[Optional[int], bool, float]] = {}

    def configure(
        self,
        topic_groups: Iterable[Iterable[str]] = (),
        repartitions: Iterable[tuple[Topic, Iterable[Topic]]] = (),
    ):
        """
        Set the topology the watermarks are tracked for.

        This method must be called before the partitions are assigned.
        It resets the previously tracked state.

        :param topic_groups: groups of names of the topics that are processed together
            (e.g. concatenated or joined). Topics missing here form their own groups.
        :param repartitions: tuples of `(<repartition topic>, <upstream topics>)`
            for each repartition done by the application.
        """
        self._inputs.clear()
        self._tasks.clear()
        self._produced.clear()
        self._topic_groups.clear()
        self._repartition_sources.clear()
        self._repartition_targets.clear()

        for group in topic_groups:
            names = sorted(group)
            group_name = "+".join(names)
            for name in names:
                self._topic_groups[name] = group_name

        for repartition_topic, source_topics in repartitions:
            sources = self._repartition_sources.setdefault(repartition_topic.name, [])
            for source_topic in source_topics:
                num_partitions = source_topic.broker_config.num_partitions or 1
                sources.extend((source_topic.name, p) for p in range(num_partitions))
                self._repartition_targets.setdefault(source_topic.name, []).append(
                    repartition_topic
                )

    @property
    def partitions(self) -> list[_TP]:
        """
        Topic partitions the watermarks are currently tracked for.
        """
        return list(self._inputs)

    def on_assign(self, topic: str, partition: int):
        """
        Start tracking the watermark of the topic partition.
        """
        self._get_or_create_input((topic, partition))

    def on_revoke(self, topic: str, partition: int):
        """
        Stop tracking the watermark of the topic partition.
        """
        tp = (topic, partition)
        self._inputs.pop(tp, None)
        self._produced.pop(tp, None)
        task_key = (self._group(topic), partition)
        if not any((self._group(t), p) == task_key for t, p in self._inputs):
            self._tasks.pop(task_key, None)

    def reset(self):
        """
        Forget the watermarks of all assigned partitions and start tracking them anew.

        It must be called when the processing is rewound to the last committed
        checkpoint without the partitions being re-assigned (e.g. on sink backpressure).
        Otherwise, the watermarks would be ahead of the restored state, and the records
        processed again would be treated as late.
        """
        partitions = self.partitions
        self._inputs.clear()
        self._tasks.clear()
        self._produced.clear()
        for tp in partitions:
            self._get_or_create_input(tp)

    def store(self, topic: str, partition: int, timestamp: int, default: bool):
        """
        Update the watermark of the topic partition with the timestamp of the record
        it has just read.

        :param topic: topic name.
        :param partition: partition number.
        :param timestamp: record timestamp in milliseconds.
        :param default: whether the timestamp is assigned by the default mechanism
            (i.e. it's the Kafka message timestamp or the one extracted via
            the Topic `timestamp_extractor`).
            The timestamps assigned via `StreamingDataFrame.set_timestamp()`
            are non-default, and they always win over the default ones.
        """
        if timestamp < 0:
            raise ValueError("Watermark cannot be negative.")
        self._get_or_create_input((topic, partition)).store(
            timestamp=timestamp, default=default
        )

    def receive(self, topic: str, partition: int, marker: WatermarkMarker):
        """
        Process the marker read from the partition of the repartition topic.

        :param topic: name of the repartition topic the marker is read from.
        :param partition: partition number the marker is read from.
        :param marker: the marker.
        """
        logger.debug(
            f"Received watermark marker {marker}. topic={topic} partition={partition}"
        )
        self._get_or_create_input((topic, partition)).receive(marker)

    def set_idle_since(self, topic: str, partition: int, idle_since: Optional[float]):
        """
        Tell for how long the topic partition has had nothing to read.

        :param topic: topic name.
        :param partition: partition number.
        :param idle_since: the monotonic time since which the partition has had
            nothing left to read, or `None` if it has unread data or is paused.
        """
        input_ = self._inputs.get((topic, partition))
        if input_ is not None:
            input_.idle_since = idle_since

    def due(self) -> bool:
        """
        Check if it's time to re-evaluate the watermarks.
        """
        return (
            self._last_advanced is None
            or self._clock() >= self._last_advanced + self._interval
        )

    def advance(self) -> list[tuple[str, int, int]]:
        """
        Re-evaluate the watermarks of the tasks.

        :return: a list of `(<topic>, <partition>, <watermark>)` for the partitions
            which watermarks have advanced. These watermarks must be passed through
            the corresponding StreamingDataFrames.
        """
        now = self._clock()
        self._last_advanced = now

        tasks: dict[tuple[str, int], list[_TP]] = {}
        for tp in self._inputs:
            tasks.setdefault((self._group(tp[0]), tp[1]), []).append(tp)

        advanced = []
        for task_key, tps in tasks.items():
            task = self._tasks.get(task_key)
            if task is None:
                task = self._tasks[task_key] = _Task()

            timestamp = self._task_timestamp(task=task, tps=tps, now=now)
            if timestamp is not None and (
                task.timestamp is None or timestamp > task.timestamp
            ):
                task.timestamp = timestamp

            if task.timestamp is not None and task.timestamp != task.dispatched:
                task.dispatched = task.timestamp
                for topic, partition in tps:
                    advanced.append((topic, partition, task.timestamp))
        return advanced

    def produce_markers(self) -> bool:
        """
        Write the watermarks of the assigned partitions to the repartition topics
        they produce data to.

        A marker is written when the watermark of the partition or its idleness changes,
        and it is repeated periodically otherwise.

        :return: `True` if any markers were produced, `False` otherwise.
        """
        if not self._repartition_targets:
            return False

        now = self._clock()
        produced = False
        for tp, input_ in self._inputs.items():
            targets = self._repartition_targets.get(tp[0])
            if not targets:
                continue

            timestamp = input_.timestamp()
            idle = input_.idle(now, self._idle_timeout)
            if timestamp is None and not idle:
                # Nothing is known about this partition yet.
                # The downstream tasks keep waiting for it.
                continue

            last = self._produced.get(tp)
            if (
                last is not None
                and last[0] == timestamp
                and last[1] == idle
                and now - last[2] < self._marker_keepalive
            ):
                continue

            marker = WatermarkMarker(
                topic=tp[0], partition=tp[1], timestamp=timestamp, idle=idle
            )
            logger.debug(f"Produce watermark marker {marker}")
            value = marker.dumps()
            for target in targets:
                for partition in range(target.broker_config.num_partitions or 1):
                    self._producer.produce(
                        topic=target.name,
                        value=value,
                        headers=marker.headers,
                        partition=partition,
                        timestamp=timestamp,
                    )
            self._produced[tp] = (timestamp, idle, now)
            produced = True
        return produced

    def get_watermark(self, topic: str, partition: int) -> Optional[int]:
        """
        Get the current watermark of the task the topic partition belongs to.

        :return: the watermark in milliseconds or `None` if it's not known yet.
        """
        task = self._tasks.get((self._group(topic), partition))
        return task.timestamp if task is not None else None

    def _task_timestamp(self, task: _Task, tps: list[_TP], now: float) -> Optional[int]:
        idle_timeout = self._idle_timeout
        active: list[Optional[int]] = []
        known: list[int] = []
        for tp in tps:
            input_ = self._inputs[tp]
            timestamp = input_.timestamp()
            if not input_.idle(now, idle_timeout):
                active.append(timestamp)
            elif timestamp is not None:
                known.append(timestamp)

        if active:
            # At least one input has more data to come.
            # The watermark is unknown if any of such inputs has not reported yet.
            if task.all_idle_since is not None:
                logger.debug(f"Inputs {tps} are active again")
                task.all_idle_since = None
            return None if None in active else min(active)  # type: ignore[type-var]

        # All inputs are idle, and none of them holds the watermark back
        if task.timestamp is not None:
            known.append(task.timestamp)
        if not known:
            return None
        base = max(known)
        if task.all_idle_since is None:
            task.all_idle_since = now
            task.tick_base = base
            logger.debug(
                f"Inputs {tps} are idle; watermark={format_timestamp(base)} "
                f"idle_advance={self._idle_advance}"
            )
        if self._idle_advance == "tick":
            elapsed_ms = int((now - task.all_idle_since) * 1000)
            return max(base, task.tick_base + elapsed_ms)
        return base

    def _group(self, topic: str) -> str:
        return self._topic_groups.get(topic, topic)

    def _get_or_create_input(self, tp: _TP) -> _Input:
        input_ = self._inputs.get(tp)
        if input_ is None:
            sources = self._repartition_sources.get(tp[0])
            if sources is not None:
                input_ = _RepartitionInput(sources=sources)
            else:
                input_ = _SourceInput()
            self._inputs[tp] = input_
        return input_
