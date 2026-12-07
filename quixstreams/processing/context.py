import dataclasses
import logging
import time
from typing import Optional

from quixstreams.checkpointing import Checkpoint
from quixstreams.dataframe import DataFrameRegistry
from quixstreams.exceptions import QuixException
from quixstreams.internal_consumer import InternalConsumer
from quixstreams.internal_producer import InternalProducer
from quixstreams.sinks import SinkManager
from quixstreams.state import StateStoreManager
from quixstreams.utils.printing import Printer

__all__ = ("ProcessingContext",)

logger = logging.getLogger(__name__)


class CheckpointNotInitialized(QuixException): ...


@dataclasses.dataclass
class ProcessingContext:
    """
    A class to share processing-related objects
    between `Application` and `StreamingDataFrame` instances.
    """

    commit_interval: float
    producer: InternalProducer
    consumer: InternalConsumer
    state_manager: StateStoreManager
    sink_manager: SinkManager
    dataframe_registry: DataFrameRegistry
    commit_every: int = 0
    exactly_once: bool = False
    printer: Printer = Printer()
    # Wall-clock budget (seconds) for each bounded flush on the revoke path.
    # -1.0 = librdkafka "infinite" (preserves legacy behavior if unset); the
    # Application always supplies ApplicationConfig.revoke_flush_timeout.
    revoke_flush_timeout: float = -1.0
    # "max.poll.interval.ms" and "transaction.timeout.ms" in seconds. The
    # checkpoint uses them to limit the time of the TTL sweeps and to warn when
    # a commit gets close to a timeout.
    max_poll_interval: Optional[float] = None
    transaction_timeout: Optional[float] = None

    _checkpoint: Optional[Checkpoint] = dataclasses.field(
        init=False, repr=False, default=None
    )
    # Next source offsets established by recovery, including empty inputs that
    # cannot advance through normal message processing. Keep them across retries.
    _offset_resets: dict[tuple[str, int], int] = dataclasses.field(
        init=False, repr=False, default_factory=dict
    )

    @property
    def checkpoint(self) -> Checkpoint:
        if self._checkpoint is None:
            raise CheckpointNotInitialized("Checkpoint has not been initialized yet")
        return self._checkpoint

    def store_offset(self, topic: str, partition: int, offset: int):
        """
        Store the offset of the processed message to the checkpoint.

        :param topic: topic name
        :param partition: partition number
        :param offset: message offset
        """
        self.checkpoint.store_offset(topic=topic, partition=partition, offset=offset)

    def store_offset_reset(self, topic: str, partition: int, offset: int):
        """Record a recovery seek's next offset for a successful checkpoint.

        This does not count as processing a message or establish a rewind offset.
        The reset remains pending until state recovery and checkpointing finish.
        """
        self._offset_resets[(topic, partition)] = offset

    def discard_offset_reset(self, topic: str, partition: int):
        """Forget a pending reset when its partition is revoked or lost."""
        self._offset_resets.pop((topic, partition), None)

    def init_checkpoint(self):
        """
        Initialize a new checkpoint
        """
        self._checkpoint = Checkpoint(
            commit_interval=self.commit_interval,
            commit_every=self.commit_every,
            state_manager=self.state_manager,
            producer=self.producer,
            consumer=self.consumer,
            sink_manager=self.sink_manager,
            dataframe_registry=self.dataframe_registry,
            exactly_once=self.exactly_once,
            revoke_flush_timeout=self.revoke_flush_timeout,
            max_poll_interval=self.max_poll_interval,
            transaction_timeout=self.transaction_timeout,
            offset_resets=self._offset_resets,
        )

    def commit_checkpoint(self, force: bool = False, revoking: bool = False):
        """
        Attempts finalizing the current Checkpoint only if the Checkpoint is "expired",
        or `force=True` is passed, otherwise do nothing.

        To finalize: the Checkpoint will be committed if it has any stored offsets,
        else just close it. A new Checkpoint is then created.

        :param force: if `True`, commit the Checkpoint before its expiration deadline.
        :param revoking: if `True`, commit as part of a partition revoke, enabling
            "fast revoke" (skip the local state flush for changelog-backed stores).
        """
        if self.checkpoint.expired() or force:
            if self.checkpoint.empty():
                self.checkpoint.close(revoking=revoking)
            else:
                logger.debug(f"Committing a checkpoint; forced={force}")
                start = time.monotonic()
                self.checkpoint.commit(revoking=revoking)
                elapsed = round(time.monotonic() - start, 2)
                logger.debug(
                    f"Committed a checkpoint; forced={force}, time_elapsed={elapsed}s"
                )
            self.init_checkpoint()

    def __enter__(self):
        self.sink_manager.start_sinks()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._offset_resets.clear()
        if self.exactly_once:
            try:
                self.producer.abort_transaction(5)
            except Exception as exc:
                if exc_val is None:
                    raise
                # The application already stops with an error. A fenced
                # producer also rejects the abort; that second error must not
                # replace the first one.
                logger.warning(
                    "Could not abort the Kafka transaction during shutdown: %s", exc
                )
        self.printer.clear()
