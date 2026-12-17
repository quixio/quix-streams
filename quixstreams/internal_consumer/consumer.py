import logging
from time import monotonic
from typing import Callable, Iterator, Optional, Union

from confluent_kafka import Consumer, KafkaError, TopicPartition

from quixstreams.error_callbacks import ConsumerErrorCallback, default_on_consumer_error
from quixstreams.exceptions import PartitionAssignmentError
from quixstreams.kafka import AutoOffsetReset, BaseConsumer, ConnectionConfig
from quixstreams.kafka.consumer import RebalancingCallback, raise_for_msg_error
from quixstreams.models import (
    MessageContext,
    RawConfluentKafkaMessageProto,
    Row,
    SuccessfulConfluentKafkaMessageProto,
    Topic,
)
from quixstreams.models.serializers.exceptions import IgnoreMessage
from quixstreams.models.watermarks import WatermarkMarker, is_watermark_marker

from .buffering import InternalConsumerBuffer

logger = logging.getLogger(__name__)

__all__ = ("InternalConsumer",)


def _validate_message_batch(
    messages: list[RawConfluentKafkaMessageProto], on_error: ConsumerErrorCallback
) -> Iterator[SuccessfulConfluentKafkaMessageProto]:
    for message in messages:
        try:
            message = raise_for_msg_error(message)
            yield message
        except Exception as exc:
            to_suppress = on_error(exc, message, logger)
            if to_suppress:
                continue
            raise


class InternalConsumer(BaseConsumer):
    _backpressure_resume_at: float

    def __init__(
        self,
        broker_address: Union[str, ConnectionConfig],
        consumer_group: str,
        auto_offset_reset: AutoOffsetReset,
        auto_commit_enable: bool = True,
        on_commit: Optional[
            Callable[[Optional[KafkaError], list[TopicPartition]], None]
        ] = None,
        extra_config: Optional[dict] = None,
        on_error: Optional[ConsumerErrorCallback] = None,
        max_partition_buffer_size: int = 10000,
    ):
        """
        A consumer class that is capable of deserializing Kafka messages to Rows
        according to the Topics deserialization settings.

        It overrides `.subscribe()` method of Consumer class to accept `Topic`
        objects instead of strings.

        :param broker_address: Connection settings for Kafka.
            Accepts string with Kafka broker host and port formatted as `<host>:<port>`,
            or a ConnectionConfig object if authentication is required.
        :param consumer_group: Kafka consumer group.
            Passed as `group.id` to `confluent_kafka.Consumer`
        :param auto_offset_reset: Consumer `auto.offset.reset` setting.
            Available values:
              - "earliest" - automatically reset the offset to the smallest offset
              - "latest" - automatically reset the offset to the largest offset
        :param auto_commit_enable: If true, periodically commit offset of
            the last message handed to the application. Default - `True`.
        :param on_commit: Offset commit result propagation callback.
            Passed as "offset_commit_cb" to `confluent_kafka.Consumer`.
        :param extra_config: A dictionary with additional options that
            will be passed to `confluent_kafka.Consumer` as is.
            Note: values passed as arguments override values in `extra_config`.
        :param on_error: a callback triggered when InternalConsumer fails
            to get and deserialize a new message.
            If consumer fails and the callback returns `True`, the exception
            will be logged but not propagated.
            The default callback logs an exception and returns `False`.
        :param max_partition_buffer_size: the maximum number of messages to buffer per topic partition to consider it full.
            The buffering is used to consume messages in-order between different topics.
            Note that the actual number of buffered messages can be higher
            Default - `10000`.
        """
        super().__init__(
            broker_address=broker_address,
            consumer_group=consumer_group,
            auto_offset_reset=auto_offset_reset,
            auto_commit_enable=auto_commit_enable,
            on_commit=on_commit,
            # Ask the client to report when it reaches the end of a partition.
            # It tells the partitions that have nothing left to read apart
            # from the ones that are waiting for their turn to be processed.
            extra_config={"enable.partition.eof": True, **(extra_config or {})},
        )
        self._on_error: ConsumerErrorCallback = on_error or default_on_consumer_error
        # A mapping of <(topic, partition): monotonic time> for the partitions
        # that have been read to the end
        self._end_reached_at: dict[tuple[str, int], float] = {}
        self._topics: dict[str, Topic] = {}
        self._backpressurred_tps: set[TopicPartition] = set()
        self._max_partition_buffer_size = max_partition_buffer_size
        self._buffer = InternalConsumerBuffer(
            max_partition_buffer_size=self._max_partition_buffer_size
        )
        self.reset_backpressure()

    def subscribe(
        self,
        topics: list[Topic],
        on_assign: Optional[RebalancingCallback] = None,
        on_revoke: Optional[RebalancingCallback] = None,
        on_lost: Optional[RebalancingCallback] = None,
    ):
        """
        Set subscription to supplied list of topics.
        This replaces a previous subscription.

        This method also updates the internal mapping with topics that is used
        to deserialize messages to Rows.

        :param topics: list of `Topic` instances to subscribe to.
        :param callable on_assign: callback to provide handling of customized offsets
            on completion of a successful partition re-assignment.
        :param callable on_revoke: callback to provide handling of offset commits to
            a customized store on the start of a rebalance operation.
        :param callable on_lost: callback to provide handling in the case the partition
            assignment has been lost. Partitions that have been lost may already be
            owned by other members in the group and therefore committing offsets,
            for example, may fail.
        """
        topics_map = {t.name: t for t in topics}
        topics_names = list(topics_map.keys())

        def _on_assign(consumer: Consumer, partitions: list[TopicPartition]):
            buffer_partitions = [
                tp for tp in partitions if not self._topics[tp.topic].is_changelog
            ]
            self._buffer.assign_partitions(buffer_partitions)
            if on_assign is not None:
                on_assign(consumer, partitions)

        def _on_revoke(consumer: Consumer, partitions: list[TopicPartition]):
            buffer_partitions = [
                tp for tp in partitions if not self._topics[tp.topic].is_changelog
            ]
            self._buffer.revoke_partitions(buffer_partitions)
            self._forget_end_reached(partitions)
            if on_revoke is not None:
                on_revoke(consumer, partitions)

        def _on_lost(consumer: Consumer, partitions: list[TopicPartition]):
            buffer_partitions = [
                tp for tp in partitions if not self._topics[tp.topic].is_changelog
            ]
            self._buffer.revoke_partitions(buffer_partitions)
            self._forget_end_reached(partitions)
            if on_lost is not None:
                on_lost(consumer, partitions)

        super()._subscribe(
            topics=topics_names,
            on_assign=_on_assign,
            on_revoke=_on_revoke,
            on_lost=_on_lost,
        )
        self._topics = topics_map

    @property
    def consumer_exists(self) -> bool:
        return self._inner_consumer is not None

    def poll(
        self, timeout: Optional[float] = None
    ) -> Optional[RawConfluentKafkaMessageProto]:
        """
        Consumes a single message, calls callbacks and returns events.

        The "end of partition" events are tracked internally and never returned:
        the method keeps polling until a message arrives or the timeout expires.
        """
        if timeout is None or timeout < 0:
            while True:
                msg = super().poll(timeout=timeout)
                if msg is None or not self._track_end_reached(msg):
                    return msg

        deadline = monotonic() + timeout
        remaining = timeout
        while True:
            msg = super().poll(timeout=remaining)
            if msg is None or not self._track_end_reached(msg):
                return msg
            remaining = deadline - monotonic()
            if remaining <= 0:
                return None

    def consume(
        self, num_messages: int = 1, timeout: Optional[float] = None
    ) -> list[RawConfluentKafkaMessageProto]:
        """
        Consumes a list of messages (possibly empty on timeout).

        The "end of partition" events are tracked internally and never returned:
        the method keeps polling until messages arrive or the timeout expires.
        """
        track_end_reached = self._track_end_reached
        deadline = None if timeout is None or timeout < 0 else monotonic() + timeout
        remaining = timeout
        while True:
            events = super().consume(num_messages=num_messages, timeout=remaining)
            messages = [msg for msg in events if not track_end_reached(msg)]
            if messages or not events:
                # Either there are messages to return or the timeout has expired
                return messages
            if deadline is not None:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    return messages

    def idle_since(self, topic: str, partition: int) -> Optional[float]:
        """
        Check for how long the assigned partition has had nothing left to read.

        The partition has nothing to read when it is consumed to the end, and all
        consumed messages are passed to the application.
        A partition that is waiting for other partitions to be processed is not idle
        if it has unread messages.

        :param topic: topic name
        :param partition: partition number
        :return: the monotonic time when the partition was read to the end,
            or `None` if it has unread messages, paused, or its state is not known yet.
        """
        key = (topic, partition)
        for tp in self._backpressurred_tps:
            if tp.topic == topic and tp.partition == partition:
                # Nothing is fetched for the paused partitions,
                # so it's not known if they have new messages.
                return None

        if self._buffer.has_messages(topic=topic, partition=partition):
            return None

        end_reached_at = self._end_reached_at.get(key)
        if end_reached_at is None:
            # Fallback for the cases when the client doesn't report the end again
            # (e.g. after seeking back and reading the same messages one more time).
            # It works only when the last offset in the partition is a message:
            # the position never reaches the high watermark if the log ends
            # with a transaction marker.
            try:
                tp = TopicPartition(topic=topic, partition=partition)
                position, *_ = self.position([tp])
                _, high = self.get_watermark_offsets(partition=tp, cached=True)
            except Exception:
                return None
            if 0 <= high <= position.offset:
                end_reached_at = self._end_reached_at[key] = monotonic()
        return end_reached_at

    def poll_row(
        self, timeout: Optional[float] = None, buffered: bool = False
    ) -> Union[Row, list[Row], None]:
        """
        Consumes a single message and deserialize it to Row or a list of Rows.

        The message is deserialized according to the corresponding Topic.
        If deserializer raises `IgnoreValue` exception, this method will return None.
        If Kafka returns an error, it will be raised as exception.

        :param timeout: poll timeout seconds
        :param buffered: when `True`, the consumer will read messages in batches and buffer them for the timestamp-order processing
            across multiple topic partitions with the same number.
            Normally, it should be True if the application uses joins or concatenates topics.
            Note: buffered and non-buffered calls should not be mixed within the same application.
            Default - `False`.
        :return: single Row, list of Rows or None
        """
        if buffered:
            msg = self._poll_buffered(timeout=timeout)
        else:
            msg = self._poll_unbuffered(timeout=timeout)

        if msg is None:
            return None

        topic_name = msg.topic()
        try:
            topic = self._topics[topic_name]
            if topic.is_repartition and msg.key() is None:
                headers = msg.headers()
                if is_watermark_marker(headers):
                    # The message is a watermark of the upstream partition.
                    # It is never deserialized with the topic deserializers.
                    return Row(
                        value=WatermarkMarker.loads(msg.value() or b""),
                        key=None,
                        timestamp=msg.timestamp()[1],
                        context=MessageContext(
                            topic=topic_name,
                            partition=msg.partition(),
                            offset=msg.offset(),
                            size=len(msg),
                            leader_epoch=msg.leader_epoch(),
                        ),
                        headers=headers,
                    )
            row_or_rows = topic.row_deserialize(message=msg)
            return row_or_rows
        except IgnoreMessage:
            # Deserializer decided to ignore the message
            return None
        except Exception as exc:
            to_suppress = self._on_error(exc, msg, logger)
            if to_suppress:
                return None
            raise

    def close(self):
        super().close()
        self.reset_backpressure()
        self._buffer.close()
        self._end_reached_at.clear()
        self._inner_consumer = None

    def _track_end_reached(self, msg: RawConfluentKafkaMessageProto) -> bool:
        """
        Track which partitions are read to the end.

        :return: `True` if the message is the "end of partition" event
            and must not be processed further, otherwise `False`.
        """
        error = msg.error()
        if error is None:
            # A new message means the partition has data again
            if self._end_reached_at:
                self._end_reached_at.pop(
                    (msg.topic(), msg.partition()),  # type: ignore[arg-type]
                    None,
                )
            return False
        if error.code() == KafkaError._PARTITION_EOF:  # noqa: SLF001
            self._end_reached_at.setdefault(
                (msg.topic(), msg.partition()),  # type: ignore[arg-type]
                monotonic(),
            )
            return True
        return False

    def _forget_end_reached(self, partitions: list[TopicPartition]):
        for tp in partitions:
            self._end_reached_at.pop((tp.topic, tp.partition), None)

    @property
    def backpressured_tps(self) -> set[TopicPartition]:
        return self._backpressurred_tps

    def trigger_backpressure(
        self,
        offsets_to_seek: dict[tuple[str, int], int],
        resume_after: float,
    ):
        """
        Pause all partitions for the certain period of time and seek the partitions
        provided in the `offsets_to_seek` dict.

        This method is supposed to be called in case of backpressure from Sinks.
        """
        resume_at = monotonic() + resume_after
        self._backpressure_resume_at = min(self._backpressure_resume_at, resume_at)

        changelog_topics = {k for k, v in self._topics.items() if v.is_changelog}
        for tp in self.assignment():
            # Pause only data TPs, excluding changelog TPs
            if tp.topic in changelog_topics:
                continue

            position, *_ = self.position([tp])
            logger.debug(
                f'Pausing topic partition "{tp.topic}[{tp.partition}]" for {resume_after}s; '
                f"position={position.offset}"
            )
            self.pause(partitions=[tp])
            self._buffer.clear(topic=tp.topic, partition=tp.partition)
            self._end_reached_at.pop((tp.topic, tp.partition), None)

            # Seek the TP back to the "offset_to_seek" to start from it on resume.
            # The "offset_to_seek" is provided by the Checkpoint and is expected to be the
            # first offset processed in the checkpoint.
            # There may be no offset for the TP if no message has been processed yet.
            seek_offset = offsets_to_seek.get((tp.topic, tp.partition))
            if seek_offset is not None:
                logger.debug(
                    f'Seek the paused partition "{tp.topic}[{tp.partition}]" back to '
                    f"offset {seek_offset}"
                )
                self.seek(
                    partition=TopicPartition(
                        topic=tp.topic, partition=tp.partition, offset=seek_offset
                    )
                )

            self._backpressurred_tps.add(tp)

    def resume_backpressured(self):
        """
        Resume consuming from assigned data partitions after the wait period has elapsed.
        """
        if self._backpressure_resume_at > monotonic():
            return

        # Resume the previously backpressured TPs
        for tp in self._backpressurred_tps:
            logger.debug(f'Resuming topic partition "{tp.topic}[{tp.partition}]"')
            self.resume(partitions=[tp])
        self.reset_backpressure()

    def reset_backpressure(self):
        # Reset the timeout back to its initial state
        self._backpressure_resume_at = float("inf")
        self._backpressurred_tps.clear()

    def _poll_unbuffered(
        self, timeout: Optional[float] = None
    ) -> Optional[SuccessfulConfluentKafkaMessageProto]:
        """
        Poll messages in a usual way and validate the errors
        """
        try:
            # Poll messages the usual way and validate them
            raw_msg = self.poll(timeout=timeout)
            if raw_msg is None:
                return None
            return raise_for_msg_error(raw_msg)
        except PartitionAssignmentError:
            # Always propagate errors happened during assignment
            raise
        except Exception as exc:
            to_suppress = self._on_error(exc, None, logger)
            if to_suppress:
                return None
            raise

    def _poll_buffered(
        self, timeout: Optional[float] = None
    ) -> Optional[SuccessfulConfluentKafkaMessageProto]:
        """
        Poll messages in a buffered way to provide in-order reads across multiple
        topic partitions with the same partition number.
        """

        # Probe the buffer and return immediately if there's data available
        msg = self._buffer.pop()
        if msg is None:
            # If the buffer is empty, feed it and try the probing again
            self._feed_buffer(timeout=timeout)
            msg = self._buffer.pop()

        return msg

    def _feed_buffer(self, timeout: Optional[float] = None):
        """
        Feed the internal buffer and pause or resume the assigned partitions for the
        balanced consumption.

        :param timeout: the maximum time in seconds to wait for the next batch of messages.
        """
        try:
            messages = self.consume(
                num_messages=self._max_partition_buffer_size, timeout=timeout
            )
        except PartitionAssignmentError:
            # Always propagate errors happened during assignment
            raise
        except Exception as exc:
            to_suppress = self._on_error(exc, None, logger)
            if not to_suppress:
                raise
            messages = []

        # Get the recent cached high watermarks
        high_watermarks: dict[tuple[str, int], int] = {}
        for tp in self.assignment():
            topic_obj = self._topics[tp.topic]
            if not topic_obj.is_changelog:
                _, high = self.get_watermark_offsets(partition=tp, cached=True)
                high_watermarks[(tp.topic, tp.partition)] = high

        # Create a generator to validate messages
        valid_messages = _validate_message_batch(messages, on_error=self._on_error)

        # Feed the batch and the watermarks to the buffer
        self._buffer.feed(messages=valid_messages, high_watermarks=high_watermarks)

        # Resume partitions with empty buffers
        for topic, partition in self._buffer.resume_empty():
            tp = TopicPartition(topic=topic, partition=partition)
            # Make sure we don't resume partitions if they're backpressured
            if not tp in self._backpressurred_tps:
                self.resume([tp])

        # Pause partitions with full buffers to consume data
        # from other partitions on the next call
        for topic, partition in self._buffer.pause_full():
            self.pause([TopicPartition(topic=topic, partition=partition)])
