import itertools
import logging
import time
from abc import abstractmethod
from threading import Thread
from typing import Dict, Iterable, Optional, Tuple

from confluent_kafka import KafkaError, KafkaException, TopicPartition

from quixstreams.dataframe import DataFrameRegistry
from quixstreams.internal_consumer import InternalConsumer
from quixstreams.internal_producer import InternalProducer
from quixstreams.kafka.exceptions import (
    KafkaProducerDeliveryError,
    KafkaProducerFencedError,
)
from quixstreams.sinks import SinkManager
from quixstreams.sinks.base import BaseSink, SinkBackpressureError
from quixstreams.state import (
    DEFAULT_STATE_STORE_NAME,
    PartitionTransaction,
    StateStoreManager,
)
from quixstreams.state.exceptions import StoreTransactionFailed

from .deadline import Deadline
from .exceptions import (
    CheckpointConsumerCommitError,
    CheckpointProducerTimeout,
    InvalidStoredOffset,
)

logger = logging.getLogger(__name__)

# Fallback wall-clock budget (seconds) for a bounded EOS abort on the revoke
# path when the revoke flush timeout is unset (the -1.0 "infinite" sentinel).
# Matches ProcessingContext.__exit__'s abort_transaction(5).
_FALLBACK_ABORT_TIMEOUT = 5.0

# Wall-clock budget (seconds) for a bounded EOS abort OFF the revoke path: the
# idle empty-checkpoint close in the main loop, and the backpressure early-return
# on a normal commit. Finite (never None/-1) so a coordinator outage cannot block
# the consumer thread's poll loop up to transaction.timeout.ms and risk a
# max.poll.interval.ms eviction, yet long enough that the abort's retry loop can
# ride out a brief coordinator blip. Kept comfortably under a typical Quix Cloud
# SIGTERM grace (~90-110s) so a graceful shutdown's final abort still completes
# before SIGKILL.
_IDLE_ABORT_TIMEOUT = 30.0

# Minimum wall-clock budget (seconds) reserved on the revoke path for the two
# EOS-critical ops -- the changelog producer flush (commit step 3) and the EOS
# transaction commit (step 4). The single shared revoke budget (Deadline) is
# consumed by every op via remaining(); a slow-but-successful sink flush (step 1)
# can drain it toward 0, leaving the changelog flush a ~0 timeout. That starved
# flush returns while the just-produced changelog is still in flight
# (unproduced_msg_count > 0), so the checkpoint aborts WITHOUT committing offsets
# and the new owner reprocesses -> duplicate writes to every sink on each
# rebalance whenever a sink is slow. Flooring only these two ops guarantees the
# changelog delivery + commit a fair chance to confirm before we conclude the
# changelog is undelivered. The sink flush is deliberately NOT floored: it is the
# slow, unpredictable, at-least-once/idempotent op, so a genuinely un-flushable
# sink must still time out and abort (correct). Worst-case revoke-callback Kafka
# time therefore rises from ~revoke_flush_timeout to
# ~revoke_flush_timeout + 2 * _REVOKE_FLUSH_FLOOR (the sink budget, then a floored
# changelog flush, then a floored commit); with the default 60s revoke budget
# that is ~70s -- still well under a typical max.poll.interval.ms (300s) and the
# ~90-110s Quix Cloud SIGTERM grace.
_REVOKE_FLUSH_FLOOR = 5.0

# A commit that takes at least this long (seconds) logs its time per phase at
# INFO level. Faster commits log it at DEBUG level, so a healthy application
# does not write one line for each checkpoint.
_SLOW_COMMIT_THRESHOLD = 1.0

# Warn when a commit uses at least this fraction of "max.poll.interval.ms" or
# of "transaction.timeout.ms".
_TIMEOUT_WARNING_FRACTION = 0.5

# Fraction of "transaction.timeout.ms" (exactly-once) or "max.poll.interval.ms"
# (at-least-once) that all store partitions of one checkpoint can use together
# to remove expired entries. The rest of the commit (changelog produce, producer
# flush, offsets commit) needs the remaining time.
_SWEEP_BUDGET_FRACTION = 0.25

# Counts the checkpoints that had a sweep budget. It rotates the order of the
# store partitions in the commit, so each partition is served last in turn.
_sweep_rotation = itertools.count()


class _PhaseTimer:
    """
    Record how long each phase of a checkpoint commit takes.
    """

    def __init__(self) -> None:
        self._started_at = self._phase_started_at = time.monotonic()
        self._phases: Dict[str, float] = {}

    def mark(self, phase: str) -> None:
        """Close the current phase under the name ``phase``."""
        now = time.monotonic()
        self._phases[phase] = now - self._phase_started_at
        self._phase_started_at = now

    def finished(self, phase: str) -> bool:
        return phase in self._phases

    def total(self) -> float:
        return time.monotonic() - self._started_at

    def __str__(self) -> str:
        return ", ".join(f"{name}={took:.2f}s" for name, took in self._phases.items())


class _SweepBudget:
    """
    Divide the sweep time of one commit step between the store transactions
    that remove expired entries in that step.

    Each one gets a fair share of the time that is left: a slow partition
    cannot use the time of the others, and unused time moves to the partitions
    that follow.
    """

    def __init__(
        self,
        seconds: Optional[float],
        transactions: Iterable[PartitionTransaction],
        phase: str,
        force: bool,
    ) -> None:
        self._deadline = None if seconds is None else time.monotonic() + seconds
        self._phase = phase
        self._force = force
        self._sweepers_left = sum(t.sweep_phase == phase for t in transactions)

    def assign(self, transaction: PartitionTransaction) -> None:
        """Set the share of ``transaction``. Call it just before its step."""
        if self._deadline is None:
            return
        time_left = max(0.0, self._deadline - time.monotonic())
        # A transaction that reports no sweep gets a limit too, so a sweep it
        # did not announce still has one. It does not reduce the other shares.
        transaction.set_sweep_time_limit(
            time_left / max(1, self._sweepers_left), force=self._force
        )
        if transaction.sweep_phase == self._phase:
            self._sweepers_left -= 1


class BaseCheckpoint:
    """
    Base class to keep track of state updates and consumer offsets and to checkpoint these
    updates on schedule.

    Two implementations exist:
        * one for checkpointing the Application in quixstreams/checkpoint/checkpoint.py
        * one for checkpointing the kafka source in quixstreams/sources/kafka/checkpoint.py
    """

    def __init__(
        self,
        commit_interval: float,
        commit_every: int = 0,
    ):
        self._created_at = time.monotonic()
        # When the first message of this checkpoint was processed.
        self._first_offset_at: Optional[float] = None
        # A mapping of <(topic, partition): processed offset>
        self._tp_offsets: Dict[Tuple[str, int], int] = {}
        # A mapping of <(topic, partition): starting offset> with the first
        # processed offsets within the checkpoint
        self._starting_tp_offsets: Dict[Tuple[str, int], int] = {}
        # A mapping of <(topic, partition, store_name): PartitionTransaction>
        self._store_transactions: Dict[Tuple[str, int, str], PartitionTransaction] = {}
        # Passing zero or lower will flush the checkpoint after each processed message
        self._commit_interval = max(commit_interval, 0)

        self._commit_every = commit_every
        self._total_offsets_processed = 0

    def expired(self) -> bool:
        """
        Returns `True` if checkpoint deadline has expired OR
        if the total number of processed offsets exceeded the "commit_every" limit
        when it's defined.
        """
        return (time.monotonic() - self._commit_interval) >= self._created_at or (
            0 < self._commit_every <= self._total_offsets_processed
        )

    def empty(self) -> bool:
        return not self._tp_offsets and not any(
            transaction.changed for transaction in self._store_transactions.values()
        )

    def store_offset(self, topic: str, partition: int, offset: int):
        """
        Store the offset of the processed message to the checkpoint.

        :param topic: topic name
        :param partition: partition number
        :param offset: message offset
        """
        tp = (topic, partition)
        stored_offset = self._tp_offsets.get(tp, -1)
        # A paranoid check to ensure that processed offsets always increase within the
        # same checkpoint.
        # It shouldn't normally happen, but a lot of logic relies on it,
        # and it's better to be safe.
        if offset <= stored_offset:
            raise InvalidStoredOffset(
                f"Cannot store offset smaller or equal than already processed"
                f" one: {offset} <= {stored_offset}"
            )
        self._tp_offsets[tp] = offset
        # Track the first processed offset in the transaction to rewind back to it
        # in case of sink backpressure
        if tp not in self._starting_tp_offsets:
            self._starting_tp_offsets[tp] = offset
            if self._first_offset_at is None:
                self._first_offset_at = time.monotonic()
        self._total_offsets_processed += 1

    @abstractmethod
    def close(self):
        """
        Perform cleanup (when the checkpoint is empty) instead of committing.

        Needed for exactly-once, as Kafka transactions are timeboxed.
        """

    @abstractmethod
    def commit(self):
        """
        Commit the checkpoint.
        """
        pass


class Checkpoint(BaseCheckpoint):
    """
    Checkpoint implementation used by the application
    """

    def __init__(
        self,
        commit_interval: float,
        producer: InternalProducer,
        consumer: InternalConsumer,
        state_manager: StateStoreManager,
        sink_manager: SinkManager,
        dataframe_registry: DataFrameRegistry,
        exactly_once: bool = False,
        commit_every: int = 0,
        revoke_flush_timeout: float = -1.0,
        offset_resets: Optional[Dict[Tuple[str, int], int]] = None,
        max_poll_interval: Optional[float] = None,
        transaction_timeout: Optional[float] = None,
    ):
        super().__init__(
            commit_interval=commit_interval,
            commit_every=commit_every,
        )

        self._state_manager = state_manager
        self._consumer = consumer
        self._producer = producer
        self._sink_manager = sink_manager
        self._dataframe_registry = dataframe_registry
        self._exactly_once = exactly_once
        # Wall-clock budget (seconds) for each bounded flush on the revoke path.
        # -1.0 is librdkafka "infinite", preserving the pre-existing behavior for
        # any caller that omits it; the Application always supplies it.
        self._revoke_flush_timeout = revoke_flush_timeout
        # "max.poll.interval.ms" and "transaction.timeout.ms" in seconds. They
        # give the time budget for the TTL sweeps of a commit, and the warning
        # when a commit gets close to them. None disables both.
        self._max_poll_interval = max_poll_interval
        self._transaction_timeout = transaction_timeout
        # Shared with ProcessingContext so aborted checkpoints retain resets.
        # These are next offsets, not offsets of processed messages.
        self._offset_resets = offset_resets if offset_resets is not None else {}
        if self._exactly_once:
            self._producer.begin_transaction()

    def empty(self) -> bool:
        return super().empty() and (
            not self._offset_resets or self._state_manager.recovery_required
        )

    def get_store_transaction(
        self, stream_id: str, partition: int, store_name: str = DEFAULT_STATE_STORE_NAME
    ) -> PartitionTransaction:
        """
        Get a PartitionTransaction for the given store, topic and partition.

        It will return already started transaction if there's one.

        :param stream_id: stream id
        :param partition: partition number
        :param store_name: store name
        :return: instance of `PartitionTransaction`
        """
        transaction = self._store_transactions.get((stream_id, partition, store_name))
        if transaction is not None:
            return transaction

        store = self._state_manager.get_store(
            stream_id=stream_id, store_name=store_name
        )
        transaction = store.start_partition_transaction(partition=partition)

        self._store_transactions[(stream_id, partition, store_name)] = transaction
        return transaction

    def close(self, *, revoking: bool = False):
        """
        Perform cleanup (when the checkpoint is empty) instead of committing.

        Needed for exactly-once, as Kafka transactions are timeboxed. Delegates
        to the shared abort; on this empty-checkpoint path the transaction holds
        no messages, so a healthy abort is a fast EndTxn.

        :param revoking: set to ``True`` when closing as part of a partition
            revoke (rebalance handover) so the abort stays bounded by the revoke
            budget and cannot block the rebalance callback; ``False`` (idle /
            normal close) bounds it by ``_IDLE_ABORT_TIMEOUT`` instead, long
            enough to ride out a transient coordinator blip. See
            ``_abort_transaction_if_eos``.
        """
        deadline = (
            Deadline.from_timeout(self._revoke_flush_timeout) if revoking else None
        )
        self._abort_transaction_if_eos(revoking=revoking, deadline=deadline)

    def commit(self, *, revoking: bool = False):
        """
        Commit the checkpoint.

        This method will:
         1. Flush the registered sinks if any
         2. Produce the changelogs for each state store
         3. Flush the producer to ensure everything is delivered.
         4. Commit topic offsets.
         5. Flush each state store partition to the disk.

        :param revoking: set to `True` when committing as part of a partition
            revoke (rebalance handover). Enables "fast revoke": the local state
            flush (step 5) is skipped for stores that have a changelog, since
            the changelog already holds the delta and the new owner will replay
            it. This releases the RocksDB lock much sooner. Stores without a
            changelog are always flushed to avoid state loss.

            It also arms a single per-callback wall-clock budget (``deadline``)
            derived from ``revoke_flush_timeout`` and shared by every Kafka op on
            this path -- sink flush, producer flush, transaction abort, and
            transaction commit -- so their *combined* time is bounded by one
            budget rather than a multiple of it (which could itself exceed
            ``max.poll.interval.ms``). ``None`` off the revoke path leaves every
            op with its legacy unbounded/normal behavior.
        """
        timer = _PhaseTimer()
        try:
            self._commit(revoking=revoking, timer=timer)
        except (KafkaException, SystemError) as exc:
            # The flush of a fenced producer fails with a SystemError that has
            # the KafkaException as its cause (confluent-kafka 2.15).
            kafka_exc = exc if isinstance(exc, KafkaException) else exc.__cause__
            # An error from a sink flush is not an error of this producer.
            if isinstance(kafka_exc, KafkaException) and timer.finished("sinks"):
                self._raise_if_producer_fenced(kafka_exc)
            raise
        finally:
            self._log_commit_timing(timer)

    def _raise_if_producer_fenced(self, exc: KafkaException) -> None:
        """
        Explain a fenced transactional producer.

        When the broker fences the producer, librdkafka fails the commit with
        ``_FENCED`` from the producer flush or the transaction commit, or with
        the generic ``_FATAL`` from the next produce. Neither says what
        happened, and the traceback of a failed changelog produce points at
        ``recovery.py`` although it is a normal checkpoint.
        """
        if not self._exactly_once:
            return
        error = exc.args[0] if exc.args else None
        if not isinstance(error, KafkaError):
            return
        if error.code() == KafkaError._FENCED:  # noqa: SLF001
            what = "was fenced by the broker"
        elif error.code() == KafkaError._FATAL:  # noqa: SLF001
            what = (
                "has a fatal error. With Kafka transactions the usual reason is "
                "that the broker fenced it"
            )
        else:
            return
        raise KafkaProducerFencedError(
            error,
            f"The transactional producer {what}, and the checkpoint commit "
            f"failed. The broker no longer accepts this producer, and the "
            f"application must restart. Likely causes: "
            f"1) The Kafka transaction stayed open for longer than "
            f'"transaction.timeout.ms" (default 60000), for example because a '
            f"checkpoint commit was slow on slow state storage. Increase "
            f'"transaction.timeout.ms" in "producer_extra_config", or make '
            f'the commit faster (see "commit_interval" and the RocksDBOptions '
            f'"max_evictions_per_flush" and "max_sweep_duration"). '
            f'2) A second producer started with the same "transactional.id". '
            f'Do not set a fixed "transactional.id" that more than one '
            f"application instance uses. "
            f"Original error: {error.str()}",
        ) from exc

    def _sweep_budget(self) -> Optional[float]:
        """
        The time in seconds that the store partitions of this checkpoint can
        use together to remove expired entries in one commit step, or ``None``
        when the timeouts are not known (direct ``Checkpoint`` construction).

        With exactly-once the Kafka transaction is open during the commit, so
        ``transaction.timeout.ms`` is the limit to stay below. Otherwise it is
        ``max.poll.interval.ms``.
        """
        timeout = (
            self._transaction_timeout if self._exactly_once else self._max_poll_interval
        )
        return timeout * _SWEEP_BUDGET_FRACTION if timeout is not None else None

    def _log_commit_timing(self, timer: _PhaseTimer) -> None:
        """
        Log where the commit time went, and warn when the commit gets close to
        ``max.poll.interval.ms`` or ``transaction.timeout.ms``.
        """
        total = timer.total()
        logger.log(
            logging.INFO if total >= _SLOW_COMMIT_THRESHOLD else logging.DEBUG,
            "Checkpoint: commit took %.2fs (%s)",
            total,
            timer,
        )
        if (
            self._max_poll_interval is not None
            and total >= self._max_poll_interval * _TIMEOUT_WARNING_FRACTION
        ):
            logger.warning(
                "Checkpoint: the commit took %.0fs. The consumer cannot poll "
                'during a commit, and "max.poll.interval.ms" is %.0fs. If a '
                "commit takes longer than that, the consumer leaves the group "
                "and a rebalance starts.",
                total,
                self._max_poll_interval,
            )
        # The broker starts the transaction timer at the first produce. The
        # closest known time is the end of the first processed message, so the
        # age can be too low by the time that message took. The creation time
        # of the checkpoint is not used: a state recovery can run between it
        # and the first message.
        if self._first_offset_at is None:
            return
        transaction_age = time.monotonic() - self._first_offset_at
        if (
            self._exactly_once
            and self._transaction_timeout is not None
            and transaction_age >= self._transaction_timeout * _TIMEOUT_WARNING_FRACTION
        ):
            logger.warning(
                "Checkpoint: the Kafka transaction was open for up to %.0fs, "
                'and "transaction.timeout.ms" is %.0fs. If a transaction stays '
                "open longer than that, the broker aborts it and fences the "
                'producer. Decrease "commit_interval", make the commit faster, '
                'or increase "transaction.timeout.ms".',
                transaction_age,
                self._transaction_timeout,
            )

    def _commit(self, *, revoking: bool, timer: _PhaseTimer) -> None:
        # One shared budget for the whole revoke callback; None (unbounded) off
        # the revoke path or when revoke_flush_timeout is the -1.0 sentinel.
        deadline = (
            Deadline.from_timeout(self._revoke_flush_timeout) if revoking else None
        )

        # Step 1. Flush sinks
        logger.debug("Checkpoint: flushing sinks")
        backpressured = False
        for sink in self._sink_manager.sinks:
            if backpressured:
                # Drop the accumulated data for the other sinks
                # if one of them is backpressured to limit the number of duplicates
                # when the data is reprocessed again
                sink.on_paused()
                continue

            try:
                if revoking:
                    # A slow/unreachable sink must not block the rebalance
                    # callback past max.poll.interval.ms. Each sink consumes the
                    # remaining shared budget.
                    if not self._flush_sink_bounded(sink, self._flush_budget(deadline)):
                        # Abort the open EOS transaction before the early return.
                        self._abort_transaction_if_eos(revoking=True, deadline=deadline)
                        return
                else:
                    sink.flush()
            except SinkBackpressureError as exc:
                logger.warning(
                    f'Backpressure for sink "{sink}" is detected, '
                    f"all partitions will be paused and resumed again "
                    f"in {exc.retry_after}s"
                )
                # The backpressure is detected from the sink
                # Pause the assignment to let it cool down and seek it back to
                # the first processed offsets of this Checkpoint (it must be equal
                # to the last committed offset).
                self._consumer.trigger_backpressure(
                    resume_after=exc.retry_after,
                    offsets_to_seek=self._starting_tp_offsets.copy(),
                )
                backpressured = True
        if backpressured:
            # Abort the open EOS transaction before the early return. Bounded by
            # the shared budget when this commit is itself a revoke (rebalance
            # callback); off the revoke path it uses the idle budget.
            self._abort_transaction_if_eos(revoking=revoking, deadline=deadline)
            return

        timer.mark("sinks")

        # Step 2. Produce the changelogs
        # No sweep time on a revoke: it runs inside the rebalance callback with
        # its own short budget, and the next owner waits for the store lock.
        # The sweeps then handle one entry each and continue after the rebalance.
        # That also replaces an explicit ``max_sweep_duration`` (``force``).
        sweep_seconds = 0.0 if revoking else self._sweep_budget()
        transactions = list(self._store_transactions.items())
        if sweep_seconds is not None and transactions:
            # The share of a partition is fixed before it starts, so only the
            # partitions that follow get the time it did not use. Rotate the
            # order, so each partition gets the largest share in turn.
            start = next(_sweep_rotation) % len(transactions)
            transactions = transactions[start:] + transactions[:start]
        sweep_budget = _SweepBudget(
            sweep_seconds, (t for _, t in transactions), "prepare", force=revoking
        )
        for (stream_id, partition, store_name), transaction in transactions:
            topics = self._dataframe_registry.get_topics_for_stream_id(
                stream_id=stream_id
            )
            processed_offsets = {
                topic: offset
                for (topic, partition_), offset in self._tp_offsets.items()
                if topic in topics and partition_ == partition
            }
            if transaction.failed:
                raise StoreTransactionFailed(
                    f'Detected a failed transaction for store "{store_name}", '
                    f"the checkpoint is aborted"
                )
            sweep_budget.assign(transaction)
            transaction.prepare(processed_offsets=processed_offsets)

        timer.mark("state_prepare")

        # Step 3. Flush producer to trigger all delivery callbacks and ensure that
        # all messages are produced
        logger.debug("Checkpoint: flushing producer")
        if revoking:
            # Bound the producer flush so a large undelivered changelog backlog
            # cannot consume the whole poll budget during a revoke, but FLOOR it
            # at _REVOKE_FLUSH_FLOOR (via _commit_budget) so a slow-but-successful
            # sink that already drained the shared budget cannot starve the
            # changelog delivery into a false "undelivered" abort (which would
            # force the new owner to reprocess and re-write every sink).
            try:
                unproduced_msg_count = self._producer.flush(
                    timeout=self._commit_budget(deadline)
                )
            except KafkaProducerDeliveryError:
                # A delivery callback recorded a failure (surfaced here by the
                # flush's _raise_for_error) before we could read the undelivered
                # count. Treat it exactly like an unconfirmed flush: the changelog
                # delta is not durably delivered, so abort the checkpoint without
                # committing offsets and let the new owner reprocess.
                logger.warning(
                    "Revoke: delivery failed during the producer flush; aborting "
                    "the checkpoint without committing offsets. The new owner will "
                    "reprocess (at-least-once)."
                )
                self._abort_or_purge_on_revoke(deadline)
                return
            if unproduced_msg_count > 0:
                # Changelog delivery is unconfirmed. Committing offsets now (step
                # 4) would lose the delta for a new owner that recovers from the
                # changelog on a different volume, and the still-queued messages
                # would keep delivering in the background (zombie writes) after
                # the handover. Abort without committing offsets and let the new
                # owner reprocess (at-least-once).
                logger.warning(
                    f"Revoke: producer flush timed out with "
                    f"'{unproduced_msg_count}' undelivered changelog message(s) after "
                    f"{self._revoke_flush_timeout}s; aborting the checkpoint without "
                    f"committing offsets. The new owner will reprocess "
                    f"(at-least-once)."
                )
                self._abort_or_purge_on_revoke(deadline)
                return
        else:
            unproduced_msg_count = self._producer.flush()
            if unproduced_msg_count > 0:
                raise CheckpointProducerTimeout(
                    f"'{unproduced_msg_count}' messages failed to be produced before "
                    f"the producer flush timeout"
                )

        timer.mark("producer_flush")

        # Step 4. Commit offsets to Kafka
        # Do not make a reset durable until its state recovery has completed.
        # In particular, an interrupted latest reset must retain its original
        # recovery boundary on restart. Never count resets as processed records.
        reset_offsets = (
            {} if self._state_manager.recovery_required else self._offset_resets.copy()
        )
        next_offsets = reset_offsets.copy()
        for tp, offset in self._tp_offsets.items():
            next_offsets[tp] = max(offset + 1, next_offsets.get(tp, 0))
        offsets = [
            TopicPartition(topic=topic, partition=partition, offset=offset)
            for (topic, partition), offset in next_offsets.items()
        ]

        if self._exactly_once:
            # Bound the transaction commit on the revoke path so the happy-path
            # commit cannot block the rebalance callback up to ~3x
            # transaction.timeout.ms either, but FLOOR it at _REVOKE_FLUSH_FLOOR
            # (via _commit_budget) so a slow sink that drained the shared budget
            # cannot starve the commit. None off the revoke path (deadline is
            # None) preserves the unbounded legacy behavior; the guard keeps a
            # positive app-supplied revoke_flush_timeout from bounding a normal
            # (non-revoke) commit.
            self._producer.commit_transaction(
                offsets,
                self._consumer.consumer_group_metadata(),
                timeout=(
                    self._commit_budget(deadline) if deadline is not None else None
                ),
            )
        elif offsets:
            logger.debug("Checkpoint: committing consumer")
            try:
                partitions = self._consumer.commit(offsets=offsets, asynchronous=False)
            except KafkaException as e:
                raise CheckpointConsumerCommitError(e.args[0]) from None

            for committed in partitions or []:
                if committed.error:
                    raise CheckpointConsumerCommitError(committed.error)

        timer.mark("offsets_commit")

        # Step 5. Flush state store partitions to the disk together with changelog
        # offsets.
        # Get produced offsets after flushing the producer
        produced_offsets = self._producer.offsets
        # A store with ``ttl_changelog_tombstones=False`` sweeps here and not
        # in ``prepare()``. These sweeps get a new budget of the same size:
        # the time of steps 2-4 must not leave them with nothing.
        sweep_budget = _SweepBudget(
            sweep_seconds, (t for _, t in transactions), "flush", force=revoking
        )
        for _, transaction in transactions:
            # Get the changelog topic-partition for the given transaction
            # It can be None if changelog topics are disabled in the app config
            changelog_tp = transaction.changelog_topic_partition
            # Fast revoke: when handing a partition over during a rebalance and
            # the store has a changelog, skip the local flush entirely. The
            # changelog already holds the delta (produced in step 2, its delivery
            # confirmed by the bounded flush in step 3 - an unconfirmed flush
            # aborts the checkpoint above and never reaches this point) and the
            # new owner replays it, so we avoid a slow on-disk write while
            # holding the RocksDB lock. Skipping is only safe with a changelog -
            # without one it would be state loss, so those stores still flush.
            if revoking and changelog_tp is not None:
                logger.debug(
                    "Fast revoke: skipping local state flush for changelog "
                    f"{changelog_tp}"
                )
                continue
            # The changelog offset also can be None if no updates happened
            # during transaction
            changelog_offset = (
                produced_offsets.get(changelog_tp) if changelog_tp is not None else None
            )
            sweep_budget.assign(transaction)
            transaction.flush(changelog_offset=changelog_offset)
        timer.mark("state_flush")

        for tp, offset in reset_offsets.items():
            if self._offset_resets.get(tp) == offset:
                del self._offset_resets[tp]

    def _flush_budget(self, deadline: Optional[Deadline]) -> float:
        """
        Timeout (seconds) for a SINK flush on the revoke path (``commit`` step 1):
        the remaining shared budget, or the raw ``revoke_flush_timeout`` knob (the
        ``-1.0`` "infinite" sentinel) when there is no bounded deadline (direct
        ``Checkpoint`` construction).

        The sink budget is intentionally NOT floored (contrast
        :meth:`_commit_budget`): a sink is the slow, unpredictable,
        at-least-once/idempotent op, so a genuinely un-flushable sink must be
        allowed to consume the shared budget and then time out, aborting the
        checkpoint. It is the changelog flush + commit that must be protected from
        a slow sink, not the other way round.
        """
        return (
            deadline.remaining() if deadline is not None else self._revoke_flush_timeout
        )

    def _commit_budget(self, deadline: Optional[Deadline]) -> float:
        """
        Timeout (seconds) for the EOS-critical ops on the revoke path -- the
        changelog producer flush (``commit`` step 3) and the EOS
        ``commit_transaction`` (step 4) -- FLOORED at ``_REVOKE_FLUSH_FLOOR``.

        A slow-but-successful sink flush drains ``deadline.remaining()`` toward 0;
        passing that near-zero timeout to the changelog flush would make it return
        while the just-produced changelog is still in flight
        (``unproduced_msg_count > 0``), aborting the checkpoint without committing
        offsets and forcing the new owner to reprocess (duplicate sink writes on
        every rebalance with a slow sink). Flooring guarantees these two ops a
        fair chance to confirm delivery / commit before we conclude the changelog
        is undelivered, while the sink stays the sole unbounded risk via
        :meth:`_flush_budget`.

        ``deadline is None`` (the ``-1.0`` "infinite" sentinel / direct
        construction) returns the raw ``revoke_flush_timeout`` unchanged, exactly
        like :meth:`_flush_budget`, so that path stays unbounded (a negative value
        is librdkafka "infinite" for ``flush``). NOTE the EOS ``commit_transaction``
        call site keeps its own ``deadline is None -> None`` guard, so this method
        is only reached with ``deadline is None`` from the changelog flush (where
        ``revoke_flush_timeout`` is then guaranteed negative). Off the revoke path
        a positive app-supplied ``revoke_flush_timeout`` must NOT bound a normal
        commit, hence the guard rather than routing that case through here.
        """
        if deadline is None:
            return self._revoke_flush_timeout
        return max(deadline.remaining(), _REVOKE_FLUSH_FLOOR)

    def _abort_transaction_if_eos(
        self, *, revoking: bool, deadline: Optional[Deadline] = None
    ) -> None:
        """
        Abort the open Kafka transaction when running under exactly-once.

        Every early ``return`` from ``commit()`` (bounded sink-flush
        timeout/failure, backpressure, or unconfirmed changelog delivery), and
        ``close()`` on the empty-checkpoint path, leaves the transaction opened
        in ``__init__`` still active. Aborting it here restores the invariant
        that the next ``Checkpoint`` can ``begin_transaction()`` again; without
        it librdkafka raises ``KafkaException(_STATE)`` on the next checkpoint.
        A no-op under at-least-once.

        The abort is ALWAYS bounded by a finite budget (never ``None``), passed
        as the OVERALL budget to ``InternalProducer.abort_transaction`` (all
        retries included):

        * ``revoking=True`` -- the abort runs inside the rebalance callback, so
          it draws from the shared per-callback ``deadline`` (its remaining
          budget), falling back to ``_FALLBACK_ABORT_TIMEOUT`` when there is no
          deadline (direct construction with the -1.0 sentinel). It can never
          block past ``max.poll.interval.ms`` and re-trigger the livelock this
          branch fixes.
        * ``revoking=False`` -- off the rebalance path (idle / normal
          ``close()``, backpressure on a normal commit) there is no callback
          deadline, so use ``_IDLE_ABORT_TIMEOUT``: a finite budget whose retry
          loop rides out a transient coordinator blip, while still bounding the
          consumer thread so a longer outage cannot stall its poll loop past
          ``max.poll.interval.ms`` (or overrun the SIGTERM grace on shutdown).
        """
        if not self._exactly_once:
            return
        if revoking:
            timeout = (
                deadline.remaining()
                if deadline is not None
                else _FALLBACK_ABORT_TIMEOUT
            )
        else:
            timeout = _IDLE_ABORT_TIMEOUT
        self._producer.abort_transaction(timeout)

    def _abort_or_purge_on_revoke(self, deadline: Optional[Deadline]) -> None:
        """
        Discard the current checkpoint's buffered work on the revoke path so it
        cannot leak past the partition handover. Shared exit for both revoke
        abort triggers in ``commit()`` step 3: an unconfirmed bounded flush and a
        delivery error raised by that flush.

        Under exactly-once the open transaction is aborted (bounded by the shared
        ``deadline``), which drops its buffered messages and offsets atomically.
        Under at-least-once there is no transaction, so the queued
        changelog/output messages are purged directly: those still queued cannot
        deliver after the new owner takes over, though already-transmitted
        in-flight requests may still be appended by the broker (acks voided
        locally). Either way no offsets are committed, so the new owner
        reprocesses from the last committed offset.
        """
        self._abort_transaction_if_eos(revoking=True, deadline=deadline)
        if not self._exactly_once:
            self._producer.purge()

    def _flush_sink_bounded(self, sink: BaseSink, timeout: Optional[float]) -> bool:
        """
        Flush a sink under a wall-clock bound. Used on the revoke path only.

        The base ``Sink.flush()`` has no timeout parameter, so to bound a
        truly-blocking flush without changing that contract we run it in a
        daemon worker thread joined with ``timeout``.

        :param timeout: seconds to wait for the flush. A negative value (the
            ``-1.0`` "infinite" sentinel) or ``None`` means "block until the
            flush completes": it is normalized to ``None`` for ``Thread.join``
            because CPython clamps a negative join timeout to ``0`` (returns
            immediately -> a false "flush timed out"), which contradicts the
            documented "-1.0 = infinite" contract.
        :return: ``True`` on a clean flush. Raises ``SinkBackpressureError``
            through to the caller thread so the existing backpressure handling
            in ``commit()`` still applies. Returns ``False`` (after logging a
            warning) when the flush times out or raises any other exception,
            signalling ``commit()`` to abort without committing offsets.

        Caveat: an orphaned flush thread on timeout cannot be force-killed; it
        may complete its write later, so the reprocessed batch can duplicate in
        the sink. This is acceptable under at-least-once (sinks are expected to
        be idempotent).
        """
        captured: list[Exception] = []

        def _run() -> None:
            try:
                sink.flush()
            except Exception as exc:  # captured, then re-raised/logged in joiner
                captured.append(exc)

        worker = Thread(target=_run, daemon=True)
        worker.start()
        # Map a negative/sentinel timeout to None so join blocks until done
        # (a negative join timeout would otherwise clamp to 0 and return at once).
        join_timeout = timeout if timeout is None or timeout >= 0 else None
        worker.join(join_timeout)

        if worker.is_alive():
            logger.warning(
                f'Revoke: sink "{sink}" flush timed out after {timeout}s; '
                f"aborting the checkpoint without committing offsets. The new "
                f"owner will reprocess and re-flush (at-least-once)."
            )
            return False

        if captured:
            error = captured[0]
            if isinstance(error, SinkBackpressureError):
                raise error
            logger.warning(
                f'Revoke: sink "{sink}" flush failed ({error!r}); aborting the '
                f"checkpoint without committing offsets. The new owner will "
                f"reprocess and re-flush (at-least-once)."
            )
            return False

        return True
