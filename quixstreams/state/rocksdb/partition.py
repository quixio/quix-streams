import logging
import os
import time
import weakref
from datetime import timedelta
from threading import Event
from typing import (
    Dict,
    Iterator,
    List,
    Literal,
    NamedTuple,
    Optional,
    Union,
    cast,
)

from rocksdict import AccessType, ColumnFamily, Options, Rdict, ReadOptions, WriteBatch

from quixstreams.exceptions.base import QuixException
from quixstreams.kafka.exceptions import KafkaProducerDeliveryError
from quixstreams.models import HeadersMapping
from quixstreams.state.base import (
    PartitionTransactionCache,
    StorePartition,
)
from quixstreams.state.base.migration_flush import (
    MigrationDeliveryPhase,
    MigrationFlushVerdict,
    confirm_migration_delivery,
)
from quixstreams.state.metadata import (
    CHANGELOG_CF_MESSAGE_HEADER,
    CHANGELOG_PROCESSED_OFFSETS_MESSAGE_HEADER,
    CHANGELOG_TTL_STAMPED_HEADER,
    LOCAL_ONLY_CFS,
    METADATA_CF_NAME,
    TTL_ADOPT_BACKUP_CF_NAME,
    Marker,
)
from quixstreams.state.recovery import ChangelogProducer
from quixstreams.state.rocksdb.transaction import (
    RocksDBPartitionTransaction,
    _safe_decode_stamp,
    _stamp_evidence_for,
    _ttl_to_ms,
)
from quixstreams.state.serialization import int_from_bytes, int_to_bytes
from quixstreams.utils.json import dumps as json_dumps

from ..exceptions import ChangelogFlushError, StateMigrationError
from .exceptions import (
    IncompatibleStateStoreError,
    RocksDBCorruptedError,
    RocksDBLockError,
    RocksDBOpenAborted,
)
from .metadata import (
    CHANGELOG_OFFSET_KEY,
    MIN_UPGRADEABLE_STATE_FORMAT_VERSION,
    STATE_FORMAT_VERSION,
    STATE_FORMAT_VERSION_KEY,
    TTL_ADOPT_PENDING_KEY,
    TTL_BACKFILL_IN_PROGRESS_KEY,
    TTL_BACKFILL_PENDING_CF_NAME,
    TTL_BACKFILL_PROGRESS_KEY,
    TTL_BACKFILL_STAMPED_CF_NAME,
    TTL_ENABLED_KEY,
    TTL_FORCE_FLIP_ENV_VAR,
    TTL_HIGH_WATER_KEY,
    TTL_INDEX_CF_NAME,
    TTL_MIGRATION_DONE_KEY,
    TTL_ROLLBACK_ENV_VAR,
    TTL_SWEEP_START_KEY,
    TTL_SYSTEM_CF_NAME,
)
from .open_deadline import OpenDeadline
from .options import RocksDBOptions
from .ttl_codec import (
    _MAX_PLAUSIBLE_STAMP_MS,
    SENTINEL_NEVER,
    TTL_STAMP_BYTES,
    clamp_additive_expiry,
    decode_index_key,
    decode_ttl_value,
    encode_index_key,
    encode_ttl_value,
)
from .types import RocksDBOptionsType

__all__ = ("RocksDBStorePartition",)


logger = logging.getLogger(__name__)

# A TTL sweep that takes at least this long (seconds) is logged at INFO level.
_SLOW_SWEEP_THRESHOLD = 1.0

# Census-size threshold above which the in-memory key list is logged as a
# future spill-to-disk concern.
# At ~80 B per held key, this is ~240 MB — large enough to threaten a small
# container. The backfill still proceeds in memory; the warning only flags
# that a multi-million-key store should grow a disk-spill census in future.
_CENSUS_SPILL_WARN_THRESHOLD = 3_000_000

# Progress-based bounded flush for the backfill / recovery-completion changelog
# sites. Each stamped chunk must be confirmed
# on the changelog BEFORE its stamps land in the local DB, or a crash would leave
# the local store ahead of the changelog (a peer rebuild would then diverge). We
# flush in repeated slices and fail only when a full slice delivers ZERO messages
# (no progress) — measuring lack of progress, not total time — so a large chunk
# that legitimately needs more than one slice to deliver does not trip a spurious
# ``ChangelogFlushError``. A total slice cap bounds a pathological ever-shrinking
# trickle so the loop always terminates within the consumer's poll budget.
#
# One slice; kept below the 30 s producer poll interval
# (``quixstreams.kafka.producer.PRODUCER_POLL_TIMEOUT``).
_BACKFILL_CHANGELOG_FLUSH_SLICE_S: float = 25.0
# Runaway cap: max slices before aborting even if the backlog keeps shrinking.
# Invariant: MAX_SLICES × SLICE_S — the worst-case time the flush loop can
# block — must stay BELOW the default Kafka ``max.poll.interval.ms`` (300 s,
# ``quixstreams.app._default_max_poll_interval_ms``). The flush runs INLINE on
# the consumer thread (``prepare()`` / the recovery-completion loop), so a
# longer block would breach the poll budget and trigger a rebalance
# mid-migration. 10 × 25 s = 250 s keeps a safety margin under that budget.
# Zero-progress is the primary trip (a wedged broker aborts after ~2 slices);
# this cap only bounds a pathological ever-shrinking trickle, where
# abort-and-retry is the correct outcome — a healthy per-chunk flush (bounded
# by ``legacy_backfill_chunk_size``) finishes in one or two slices.
_BACKFILL_CHANGELOG_FLUSH_MAX_SLICES: int = 10

# Sample cap for the open-time "does this unflagged store actually hold TTL
# stamps?" probe (:meth:`RocksDBStorePartition._sample_default_cf_stamp_evidence`).
# 256 mirrors the sample size :meth:`_warn_if_looks_like_v3240_upgrade` already
# uses: ONE bounded forward scan of the default CF, so the probe costs O(256)
# reads no matter how large the store. It only runs on the rare
# bookkeeping-without-flag open path, never on a normal open.
#
# Why a SAMPLE is enough: the probe asks "is EVERY value on disk a TTL stamp?"
# (unanimity, see :func:`_stamp_evidence_for`), and a counter-example is what
# refuses the flip -- so a bounded sample can only ever be over-cautious, never
# over-eager, on the axis that matters. A mid- or post-migration store is
# uniformly stamped, so a 256-key prefix of the byte-sorted key space is
# representative; a store with even one legacy value in that prefix stays legacy
# and is repaired by the ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP`` lever instead. The
# residual is a store whose first 256 keys are stamped while a later key is not:
# it flips, and that later value degrades RAW on read (``_safe_decode_stamp`` ->
# None) rather than being truncated.
_STAMP_EVIDENCE_SAMPLE_SIZE = 256


def _lever_source(option_on: bool, env_on: bool) -> str:
    """Name which surface turned an operational TTL lever on, for the open-time
    log line and the mutual-exclusion error: ``"options"``, ``"env"`` or
    ``"off"``.

    Takes the ALREADY-RESOLVED inputs rather than re-reading the environment, so
    the reported source can never disagree with the value the partition actually
    resolved (option first, environment second -- see
    ``RocksDBStorePartition.__init__``).
    """
    if option_on:
        return "options"
    if env_on:
        return "env"
    return "off"


def _own_stamp_if_stamped(value: bytes, now_ms: int) -> Optional[int]:
    """
    The value's OWN expiry stamp when it already IS a TTL stamp under the shared
    evidence rule (:func:`_stamp_evidence_for` == ``"stamped"``), else ``None``.

    Used by the live legacy backfill's don't-double-stamp guard: a value that is
    already stamped must be left byte-identical and indexed at THIS stamp
    instead of being wrapped a second time.
    """
    if _stamp_evidence_for(value, now_ms) != "stamped":
        return None
    decoded = _safe_decode_stamp(value)
    return None if decoded is None else decoded[0]


def _unwrap_double_stamp(value: bytes, now_ms: int) -> Optional[tuple[int, bytes]]:
    """
    Recognise a DOUBLE-STAMPED ``default``-CF value —
    ``outer_stamp||inner_stamp||payload`` — and return the inner
    ``(stamp, value)`` pair to keep, or ``None`` when ``value`` is a normal
    single-stamped (or un-stamped) value.

    The test is the shared evidence rule applied one level down: ``value``
    decodes as a stamp AND its payload is ITSELF classified ``"stamped"`` by
    :func:`_stamp_evidence_for` (in-window expiry, non-empty payload). No
    legitimate serializer emits eight bytes that decode to an epoch-ms inside
    ``[2000-01-01, now + 100 y]`` followed by more bytes; a live wrapping
    backfill re-stamping already-stamped v3.24.0 values does exactly that.

    The returned stamp is the INNER one: the record's original expiry. The outer
    stamp was never anything but damage, so nothing about it is preserved.
    Callers unwrap exactly once — the inner value is a valid single stamp by the
    classification above, so there is no recursion.
    """
    decoded = _safe_decode_stamp(value)
    if decoded is None:
        return None
    _, payload = decoded
    if _stamp_evidence_for(payload, now_ms) != "stamped":
        return None
    inner_stamp = cast(tuple[int, bytes], _safe_decode_stamp(payload))[0]
    return inner_stamp, payload


class _PendingCensusSurvey(NamedTuple):
    """
    Result of ONE pass over the ``__ttl_backfill_pending__`` census — every
    store-level signal the cold auto-adopt decision (``complete_recovery``
    Branch B) branches on. Computed together so the decision inputs are
    mutually consistent by construction: ``covers_default_cf`` is only proven
    when ``all_stamped`` is True, because the same pass that proves the quorum
    also point-verifies a live default-CF value per censused key (census ⊆
    default keys), which is what turns the coverage COUNT equality into SET
    equality.

    ``all_stamped`` is the 100% quorum under the shared evidence rule
    (:func:`_stamp_evidence_for`): every censused key has a live default-CF
    value that decodes as a stamp inside the plausibility window AND carries a
    non-empty payload. ``pending_count`` / ``all_past`` / ``covers_default_cf``
    are only meaningful when ``all_stamped`` is True.

    ``bare_payloads`` counts censused values that decode inside the window but
    carry an EMPTY payload — the legacy ``set_bytes()`` dedup shape ("last
    seen" epoch-ms integers). It is the store-level counter-evidence a census
    is quarantined on: a census with any bare value is never adopted. Only
    meaningful when the survey did not short-circuit on an undecodable value
    (that exit reports 0).

    ``all_past`` (max censused stamp <= the recovery clock) is carried for
    LOGGING only and never refuses adoption: liveness says nothing about
    whether the bytes are stamps, and a fully-migrated store whose short-TTL
    records expired during the restart is exactly the store that must adopt.

    Shared verbatim with ``MemoryStorePartition._survey_backfill_pending``, the
    in-memory mirror of the same decision — every field is required at both
    construction sites so neither backend can silently omit one.
    """

    pending_count: int
    all_stamped: bool
    all_past: bool
    covers_default_cf: bool
    bare_payloads: int


class _StampEvidence(NamedTuple):
    """
    Result of ONE bounded sample of the ``default`` CF
    (:meth:`RocksDBStorePartition._sample_default_cf_stamp_evidence`), the
    evidence gate of the open-time repair for an unflagged store
    (:meth:`RocksDBStorePartition._repair_unflagged_stamped_store`).

    Counters, all over the same ``sampled`` values and all derived from the
    shared evidence rule :func:`_stamp_evidence_for`:

    - ``stamped`` — values that ARE TTL stamps (in-window expiry or the
      sentinel, non-empty payload). UNANIMITY over these is what the repair
      gates on, via :attr:`unanimously_stamped` — or, for a PARTIAL count with
      no ``bare`` value, :attr:`mixed_stamped`, which the repair accepts only
      alongside on-disk proof that a migration stamped values on this volume;
    - ``bare`` — values that decode in-window but carry an EMPTY payload: the
      legacy ``set_bytes()`` dedup shape. Counter-evidence, reported in the
      refusal so an operator can see WHY the store stayed legacy;
    - ``decoded`` — values the raw validator ``_safe_decode_stamp`` accepts
      (``stamped`` + ``bare`` + out-of-window). Logging only;
    - ``future_or_sentinel`` — the subset of ``decoded`` still live at open.
      LOGGING ONLY, and it must stay that way: a store fully migrated by
      v3.24.0 with a 120 s TTL and restarted two minutes later samples 256/256
      stamps with none of them live, so gating on liveness would leave a
      TTL-stamped store in legacy mode — the crash the repair exists to
      prevent. The legacy dedup shape liveness used to stand in for is excluded
      by the non-empty-payload requirement instead.
    """

    sampled: int
    decoded: int
    future_or_sentinel: int
    stamped: int
    bare: int

    @property
    def unanimously_stamped(self) -> bool:
        """True iff the sample is non-empty and EVERY sampled value is a stamp.
        An empty ``default`` CF makes no decision (False): no flip without
        positive evidence."""
        return self.sampled > 0 and self.stamped == self.sampled

    @property
    def mixed_stamped(self) -> bool:
        """True iff the sample holds BOTH real TTL stamps and genuinely
        un-stamped values, and NO ``bare`` counter-evidence — the byte shape of a
        migration caught HALF-DONE.

        On its own this is NOT grounds to flip: it is equally the shape of a
        legacy store whose values coincidentally decode in-window. The open-time
        repair pairs it with on-disk PROOF that a TTL migration stamped values on
        THIS volume (:meth:`RocksDBStorePartition._interrupted_migration_signals`);
        with no such proof a mixed sample stays refused.

        A single ``bare`` value vetoes: the legacy ``set_bytes()`` dedup shape
        must never be read as a half-done migration, however many of its
        siblings decode in-window.
        """
        return self.bare == 0 and 0 < self.stamped < self.sampled


class RocksDBStorePartition(StorePartition):
    """
    A base class to access state in RocksDB.
    It represents a single RocksDB database.

    Responsibilities:
     1. Managing access to the RocksDB instance
     2. Creating transactions to interact with data
     3. Flushing WriteBatches to the RocksDB
     4. Maintaining the per-write TTL machinery (8-byte expiry stamp on every
        value in the user-facing default CF, secondary expiry index in
        ``__ttl_index__``, partition high-water mark, bounded sweep on
        flush, recovery filter / index rebuild on changelog replay).

    It opens the RocksDB on `__init__`. If the db is locked by another process,
    it will retry according to `open_max_retries` and `open_retry_backoff` options.

    :param path: an absolute path to the RocksDB folder
    :param options: RocksDB options. If `None`, the default options will be used.
    """

    # Class-level switch that subclasses with their own retention model
    # (windowed, timestamped) flip to ``False`` to permanently opt out of the
    # TTL stamp machinery. For general-purpose partitions this stays ``True``
    # at the class level; the **per-instance** ``uses_ttl_stamps`` (set in
    # ``__init__``) decides whether the machinery is *active* — it starts
    # ``False`` on a fresh / legacy store and flips to ``True`` only when a
    # ``state.set(..., ttl=...)`` write is detected at flush time on an empty
    # default CF (see :meth:`_flip_into_ttl_mode`). This keeps no-TTL
    # workloads byte-identical to v3.23.6 on disk and on the changelog.
    uses_ttl_stamps: bool = True

    def __init__(
        self,
        path: str,
        options: Optional[RocksDBOptionsType] = None,
        changelog_producer: Optional[ChangelogProducer] = None,
        stop_event: Optional[Event] = None,
        open_deadline: Optional[OpenDeadline] = None,
    ):
        if not options:
            options = RocksDBOptions()

        super().__init__(options.dumps, options.loads, changelog_producer)
        self._path = path
        self._options = options
        self._stop_event = stop_event
        self._open_deadline = open_deadline
        self._rocksdb_options = self._options.to_options()
        self._open_max_retries = self._options.open_max_retries
        self._open_retry_backoff = self._options.open_retry_backoff
        self._max_evictions_per_flush = self._options.max_evictions_per_flush
        # ``getattr``: a custom options class written for an earlier release
        # does not have this field.
        self._max_sweep_duration = getattr(self._options, "max_sweep_duration", None)
        # All committed index keys are >= this inclusive seek bound.
        # A prepared sweep belongs only to the cache that staged
        # its deletes, and must not keep an aborted transaction alive.
        self._sweep_start = b""
        self._sweep_sequence: Optional[int] = None
        self._prepared_sweep: Optional[
            tuple[weakref.ReferenceType[PartitionTransactionCache], bytes]
        ] = None
        # Time limit for the next sweep, set by the transaction from the
        # checkpoint's time budget. Used when ``max_sweep_duration`` is not set.
        self._sweep_time_limit: Optional[float] = None
        self._sweep_time_limit_forced = False
        # Uniform expiry for the pre-existing records of a POPULATED legacy
        # store when TTL is enabled on it. ``None`` lets the triggering
        # ``state.set(..., ttl=...)`` write derive an implicit window from its
        # own ``ttl=`` (with a WARN); a strictly positive ``timedelta`` sets
        # that window explicitly. Either way the in-place backfill runs (see
        # :meth:`backfill_legacy_records`). Read by the transaction layer
        # through this partition in ``_maybe_flip_or_reject``.
        self._legacy_records_ttl: Optional[timedelta] = self._options.legacy_records_ttl
        # Number of pre-existing records re-stamped per write-batch during the
        # one-time legacy backfill. Bounds peak transient memory to one chunk
        # (see :meth:`backfill_legacy_records`). Only consulted on the single
        # backfilling flush.
        self._legacy_backfill_chunk_size: int = self._options.legacy_backfill_chunk_size
        # When True (default), TTL evictions are produced to the changelog as
        # tombstones (via the transaction cache at prepare-time) so compaction
        # reclaims expired keys in step with the local store; when False, the
        # eviction stays local-only (the pre-change ``_run_sweep``-in-``write()``
        # path). Read once at open, immutable thereafter.
        self._ttl_changelog_tombstones: bool = self._options.ttl_changelog_tombstones
        # The two OPERATIONAL TTL LEVERS, resolved ONCE at open.
        #
        #  - rollback (``RocksDBOptions.ttl_rollback`` /
        #    ``QUIXSTREAMS_STATE_TTL_ROLLBACK``) governs the reversible COLD
        #    provisional-adoption path: on a warm restart of a provisionally
        #    adopted store it restores the originals byte-identical, on a fresh
        #    volume it suppresses the cold adopt, and it suppresses the
        #    interrupted-migration repair below (an explicit "keep this store
        #    legacy" instruction). It never touches the sound warm-deterministic
        #    path.
        #  - force-flip (``RocksDBOptions.ttl_force_flip`` /
        #    ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP``) is its inverse: it forces an
        #    unflagged store into TTL mode when the automatic repair cannot
        #    positively identify one -- a migration whose bookkeeping was dropped,
        #    or a store whose flip flag was removed while its values stayed
        #    stamped. See :meth:`_repair_unflagged_stamped_store`.
        #
        # RESOLUTION ORDER (single source of truth for both levers): the option
        # wins when explicitly ``True``; otherwise the environment variable is
        # consulted and must be exactly ``"1"``. The env path is kept so existing
        # operators are not broken, but the OPTION is the surface to prefer in
        # Quix Cloud: a deployment environment variable that is not declared in
        # the app's ``app.yaml`` is silently DROPPED on redeploy, so an env-only
        # lever can vanish between runs and leave a run's behaviour
        # unexplainable afterwards.
        # Whichever source wins is logged below, once per partition, so the
        # evidence lives in the run's own log.
        rollback_env_on = os.environ.get(TTL_ROLLBACK_ENV_VAR) == "1"
        force_flip_env_on = os.environ.get(TTL_FORCE_FLIP_ENV_VAR) == "1"
        self._ttl_rollback: bool = bool(options.ttl_rollback) or rollback_env_on
        self._ttl_force_flip: bool = bool(options.ttl_force_flip) or force_flip_env_on
        if type(self).uses_ttl_stamps:
            # Gated on the class-level flag: windowed / timestamped opt-outs give
            # neither lever any meaning, so they neither log nor raise.
            rollback_source = _lever_source(options.ttl_rollback, rollback_env_on)
            force_flip_source = _lever_source(options.ttl_force_flip, force_flip_env_on)
            if self._ttl_rollback and self._ttl_force_flip:
                # Contradictory levers. One reverts a store to legacy (stripping
                # the stamps off post-adoption writes), the other forces it into
                # TTL mode; together they would fight on every open and the
                # outcome would be decided by the resolution order in the
                # open-time block rather than by the operator. Refuse to open
                # instead, and do it BEFORE ``_init_rocksdb`` so a misconfigured
                # deployment never even touches the DB. Checked on the RESOLVED
                # values, so an option/env-var cross-combination is caught too
                # (``RocksDBOptions.__post_init__`` catches the option/option
                # case earlier, at construction).
                raise StateMigrationError(
                    f"The TTL rollback and force-flip levers are BOTH on for "
                    f"path={self._path!r} (rollback source={rollback_source}, "
                    f"force-flip source={force_flip_source}), but they are "
                    f"mutually exclusive: rollback reverts a store to legacy "
                    f"mode while force-flip forces it into TTL mode. Unset one "
                    f"of them (RocksDBOptions.ttl_rollback / "
                    f"RocksDBOptions.ttl_force_flip, or {TTL_ROLLBACK_ENV_VAR} / "
                    f"{TTL_FORCE_FLIP_ENV_VAR}) and restart."
                )
            if self._ttl_rollback:
                logger.info(
                    "TTL rollback lever: ON (source=%s) for path=%s.",
                    rollback_source,
                    self._path,
                )
            if self._ttl_force_flip:
                logger.info(
                    "TTL force-flip lever: ON (source=%s) for path=%s.",
                    force_flip_source,
                    self._path,
                )
        self._db = self._init_rocksdb()
        self._cf_cache: Dict[str, Rdict] = {}
        self._cf_handle_cache: Dict[str, ColumnFamily] = {}
        self._high_water_ms: Optional[int] = None
        # Wallclock reference captured once per changelog-recovery session
        # (lazily, on the first stamped default-CF replay). Used to judge
        # whether a replayed TTL entry is already expired and to seed the
        # post-recovery high-water (see :meth:`recover_from_changelog_message`).
        # ``None`` means no
        # stamped message has been replayed yet in this partition's lifetime;
        # a fresh partition instance per assignment is a fresh recovery session.
        self._recovery_now_ms: Optional[int] = None
        # Event-time replay-drop frontier. Snapshot of the
        # partition's persisted event-time high-water (:attr:`high_water_ms`) as
        # it stood BEFORE any changelog record replayed, captured ONCE (lazily,
        # on the first stamped default-CF replay) and frozen for the whole
        # recovery session. The replay-drop decides expiry against THIS value
        # with the exact clock + condition the live read filter uses
        # (``transaction.py``: drop iff ``high_water_ms is not None and stamp <=
        # high_water_ms``), so recovery never mass-deletes a record the live path
        # would keep. Because ``recover_from_changelog_message`` never advances
        # high-water, the frontier cannot ratchet up from replayed stamps (the
        # collapse the old ``recovery_now = high_water`` per-record clock caused).
        # ``None`` is a VALID frontier (cold restore / fresh volume) meaning
        # "drop nothing"; the ``_recovery_frontier_captured`` latch distinguishes
        # "captured as None" from "not yet captured".
        self._recovery_frontier_ms: Optional[int] = None
        self._recovery_frontier_captured: bool = False
        # Count of event-time-frontier-expired stamped records dropped during this
        # recovery's changelog replay (the latest-record-wins recovery-drop
        # filter, :meth:`recover_from_changelog_message`). Surfaced as one aggregate INFO at
        # :meth:`complete_recovery` so an operator sees the deletions instead of
        # records silently vanishing across a recovery.
        self._recovery_expired_drops: int = 0
        # Count of DOUBLE-WRAPPED (``outer_stamp||inner_stamp||payload``) records
        # unwrapped during this recovery's changelog replay
        # (:meth:`_normalize_replay_value`). Such records exist because a
        # quarantined v3.24.0 census could be handed to the live wrapping backfill,
        # which stamped already-stamped values a second time and PRODUCED them to
        # the changelog -- so those records are permanent on that topic and every
        # future rebuild of that consumer group replays them. Surfaced as one
        # aggregate WARNING at
        # :meth:`complete_recovery`.
        self._recovery_double_wrap_unwrapped: int = 0
        # Incomplete-migration detection. Set True on the first
        # header-true default-CF replay (the same condition that flips the
        # partition into TTL mode). Combined with a non-empty
        # ``__ttl_backfill_pending__`` CF at end of recovery, it marks a MIXED
        # (incomplete-migration) changelog whose leftover legacy records must be
        # completed by :meth:`complete_recovery`. False (the all-legacy first-
        # enablement case) never triggers completion.
        self._recovery_saw_stamped: bool = False
        # Survivor-derived completion default. Tracks the MAX absolute
        # expiry among replayed default-CF records that are (i) stamped /
        # header-true, (ii) non-SENTINEL, and (iii) NOT dropped by the
        # latest-record-wins wallclock filter (i.e. still in the future at
        # rebuild). When an
        # incomplete migration is completed WITHOUT ``legacy_records_ttl`` in
        # config, the leftover legacy records inherit this expiry — aligning them
        # with the surviving siblings of their own backfill cohort. ``None`` = no
        # surviving future stamp was observed (the degenerate all-expired case),
        # in which case completion falls back to SENTINEL_NEVER + a WARN rather
        # than deriving a past expiry that would mass-delete on the next sweep.
        self._recovery_max_survivor_expiry_ms: Optional[int] = None
        # Durable done-flag latch. Set True when the replicated
        # ``__ttl_system__`` marker (``TTL_MIGRATION_DONE_KEY``) is replayed this
        # recovery session. It means the source store's migration completed, so
        # :meth:`complete_recovery` flips the partition, discards any pending
        # census, and runs NO backfill/completion — the migration is never redone
        # even across a full cold rebuild. Marker absent (all pre-marker
        # changelogs) leaves this False and the existing header/pending logic
        # applies unchanged (additive back-compat).
        self._recovery_saw_migration_done: bool = False

        # Warn-once guard for the fail-safe degraded TTL read.
        # Scoped to the PARTITION, not a single checkpoint transaction, so the
        # warning fires once per partition lifetime instead of once per flush
        # (a transaction-scoped flag re-warned on every checkpoint). Set by the
        # transaction read path when a flipped partition holds a value that does
        # not decode to a valid stamp.
        self._unstamped_read_warned: bool = False

        # Warn-once guard for the legacy-read stamp guard (the mirror image of
        # ``_unstamped_read_warned``: there a FLIPPED partition holds an
        # un-stamped value, here a LEGACY-flagged partition holds a stamped one).
        # Partition-scoped for the same reason -- the offending value is
        # persistent, so a transaction-scoped flag would re-log on every
        # checkpoint. Set by the read path in
        # ``RocksDBPartitionTransaction._get_bytes`` right before it raises
        # ``StateMigrationError``; the raise itself is NOT rate-limited (only its
        # log line is), because swallowing the second occurrence would return
        # stamped bytes to the caller.
        self._stamped_legacy_read_warned: bool = False

        # Warn-once guard for the DOUBLE-WRAP read repair: a flipped partition
        # holding ``outer_stamp||inner_stamp||payload`` on disk, written by the
        # live wrapping backfill over already-stamped v3.24.0 values. The read
        # path unwraps the extra stamp instead of handing
        # ``inner_stamp||payload`` to the value deserializer; partition-scoped so
        # a whole store of such values logs once.
        self._double_wrap_read_warned: bool = False

        # Warn-once guard for an implausibly large event-time
        # timestamp ignored by :meth:`advance_high_water`. Partition-scoped (same
        # rationale as ``_unstamped_read_warned``) so a stream of mis-scaled
        # timestamps logs once, not once per record.
        self._high_water_warned: bool = False

        # Resolve the **runtime** TTL flag. Subclasses that nail
        # ``uses_ttl_stamps = False`` at the class level (windowed,
        # timestamped) stay opted-out forever. Otherwise we read the
        # persisted ``__ttl_enabled__`` flag from the metadata CF: absent
        # means "legacy mode, behave like v3.23.6"; present-and-truthy means
        # "this partition flipped into TTL mode in a previous flush".
        class_uses_ttl_stamps = type(self).uses_ttl_stamps
        if class_uses_ttl_stamps:
            self.uses_ttl_stamps = self._load_ttl_enabled_flag()
        else:
            self.uses_ttl_stamps = False

        # Whether ``__ttl_enabled__`` is known to be COMMITTED on disk, as
        # opposed to merely True in memory. The two can diverge, and that
        # divergence is a write/read asymmetry: the flush-time flip
        # (``RocksDBPartitionTransaction._maybe_flip_or_reject``) sets the runtime
        # flag at PREPARE time while the flag bytes ride the transaction cache and
        # only land at COMMIT. Any abort between the two — a rebalance, a
        # changelog produce/flush error, a failed checkpoint — leaves the
        # partition object flipped in memory with NOTHING on disk, and no later
        # transaction re-stages the flag. Every subsequent write on that object
        # then stamps inline and commits STAMPED VALUES onto a store whose
        # ``__ttl_enabled__`` was never written, so the next partition object for
        # that path opens LEGACY over stamped values and dies in the value
        # deserializer on the first read -- milliseconds after the stamped
        # record it just produced.
        #
        # :meth:`write` closes that hole by re-asserting the flag into any batch
        # it commits while this is False, so a flipped partition cannot persist a
        # stamped value without persisting the flag that makes it readable. Set
        # True only by evidence of a COMMITTED flag: loaded from disk here, or
        # written by :meth:`_stamp_flip_metadata` (an immediate durable write), or
        # after :meth:`write`'s own batch commits. Never set from a staged /
        # in-flight batch — False is the safe direction (one redundant metadata
        # put on the next flush).
        self._ttl_flag_persisted: bool = self.uses_ttl_stamps

        # Runtime mirror of the COLD-heuristic provisional-adoption marker
        # (``__ttl_adopt_pending__``). True == this store was provisionally
        # cold-adopted and is NOT yet corroborated: the pre-adoption originals live
        # in ``__ttl_adopt_backup__`` and the TTL sweep is suppressed until a
        # live ``ttl=`` write corroborates the adoption or an operator rolls back
        # via the rollback lever.
        # Loaded from disk so a warm restart of a provisional store re-arms the
        # guard. Always False for the sound warm-deterministic path (no marker) and
        # for a genuine legacy store. Set/cleared by
        # :meth:`_adopt_v3240_stamps` / :meth:`corroborate_adoption` /
        # :meth:`_rollback_provisional_adopt`.
        self._adopt_provisional: bool = class_uses_ttl_stamps and (
            self._load_adopt_pending_flag()
        )

        # Reconcile a corroboration whose LOCAL teardown was
        # interrupted by a crash. :meth:`corroborate_adoption` persists the durable
        # done-marker FIRST (changelog-first), THEN deletes the pending marker and
        # (post-commit-barrier) drops the backup CF in separate writes. Two crash
        # windows can strand local state even though corroboration already succeeded:
        #  - crash before the pending delete -> pending marker survives, which
        #    re-armed ``_adopt_provisional`` above and would pin the TTL sweep off
        #    forever;
        #  - crash after the pending delete but before the backup drop -> an orphaned
        #    ``__ttl_adopt_backup__`` CF lingers as dead state.
        # The done-marker is the durable proof of success and takes precedence over
        # either leftover: force the store out of provisional mode and finish the
        # interrupted teardown (delete pending + drop backup — both idempotent).
        # Runs BEFORE the rollback resolution below so a corroborated store
        # (done-marker present) is never rolled back. The marker probe is
        # read-only (an absent ``__ttl_system__`` CF means no marker and is never
        # created by the probe); the ``cfs_at_open`` check just short-circuits the
        # call. A cleanly-corroborated store (pending absent, backup already
        # dropped) skips the reconciliation.
        cfs_at_open = self.list_column_families()
        if (
            class_uses_ttl_stamps
            and TTL_SYSTEM_CF_NAME in cfs_at_open
            and (self._adopt_provisional or TTL_ADOPT_BACKUP_CF_NAME in cfs_at_open)
            and self._has_local_migration_done_marker()
        ):
            self._finish_interrupted_corroboration()

        # Warm/cold classification + rollback resolution, evaluated at
        # open BEFORE the persisted-flip snapshot. Six outcomes:
        #  1. rollback set on a provisionally cold-adopted store -> restore legacy
        #     (and, since the restore keeps the adopted originals byte-identical,
        #     arm the legacy-read guard below on the adoption artifacts);
        #  2. the durable migration-DONE MARKER is on disk and the
        #     ``__ttl_enabled__`` flag is absent -> flip + persist
        #     UNCONDITIONALLY. The marker is produced only at the end of a
        #     successful completion / corroboration, so it is definitive proof
        #     that this store is TTL-enabled AND fully migrated: every
        #     default-CF value it certifies is stamped. Owner of the shape that
        #     otherwise crash-loops -- a COMPLETED migration reopened
        #     unflagged (see below);
        #  3. the operator set ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP`` (or
        #     ``RocksDBOptions.ttl_force_flip``) -> flip UNCONDITIONALLY: no value
        #     sample, no artifact requirement, no non-empty-CF requirement. The
        #     manual escape hatch, and the only case an operator controls;
        #  4. warm TTL artifacts present but the ``__ttl_enabled__`` flag is absent
        #     (a preview that kept ``__ttl_index__`` / a format marker without the
        #     flag) -> deterministic in-place flip (sound positive ID);
        #  5. THIS-BRANCH migration bookkeeping present and the flag absent (a
        #     migration whose process died before it could flip, or one whose flag
        #     was deleted while its values stayed stamped) -> repair the flip when
        #     the default CF samples as UNIFORMLY stamped, or as a MIXED half-done
        #     migration backed by an interrupted-migration signal
        #     (:meth:`_repair_unflagged_stamped_store`). This case is the owner of
        #     the "migration bookkeeping + caught-up warm reopen" state, which
        #     otherwise belongs to nobody: every restart of an offset-caught-up
        #     store dies on the first ``state.get()`` because the legacy read
        #     path hands a TTL-stamped value to the value deserializer. See that
        #     method for the mechanism;
        #  6. otherwise leave the loaded flag as-is (already-flipped warm store, or
        #     a legacy / fresh-volume store whose cold census is handled at
        #     :meth:`complete_recovery`).
        #
        # THE ORDER IS A STRENGTH-OF-EVIDENCE ORDER, and it is load-bearing:
        # explicit operator intent (cases 1, 3) and durable PROOF (case 2) both
        # outrank INFERENCE from on-disk bytes (cases 4, 5). Getting this backwards
        # makes the force-flip lever useless: as the LAST arm of the chain it is
        # unreachable for any store carrying a migration artifact, because case 5
        # claims such a store first and can then decline on its own value sample.
        # The lever is set, its INFO fires on every open, and the store
        # crash-loops anyway. Never place an inference-based case above a lever
        # or a marker.
        #
        # Cases 4 and 5 are mutually exclusive BY CONSTRUCTION: the artifact set
        # case 5 keys on is EXACTLY the set :meth:`_has_warm_ttl_artifacts` vetoes
        # itself on (a v3.24.0 preview predates all of it), so at most one of the
        # two conditions can hold.
        #
        # Case 2 steals nothing from case 4: a done-marker lives in the
        # ``__ttl_system__`` CF, which is one of the artifacts
        # ``_has_warm_ttl_artifacts`` vetoes itself on, so case 4 could never have
        # claimed a marked store. It does deliberately PRE-EMPT case 5, which
        # would otherwise decide the same store on its bounded value SAMPLE. The
        # marker outranks that sample because it is durable evidence of the
        # migration itself rather than an inference from bytes: it needs no
        # sample at all, and it still flips the store in the corner where a
        # sample proves nothing -- a TTL store whose values are all legitimately
        # EMPTY (``set_bytes(key, b"")`` under a ``ttl=``) samples as ``bare``,
        # indistinguishable from the legacy dedup shape, so case 5 refuses it.
        # Flipping without the sample is non-destructive either way, because the
        # read path degrades an un-stamped value RAW (``_safe_decode_stamp`` ->
        # None) instead of truncating it.
        #
        # Both probes run for EVERY TTL-capable partition, flipped or not,
        # because the resolution below can turn a flipped store legacy (case 1)
        # and the guard-arming decision after it needs both answers either way.
        # Costs two ``list_cf`` calls plus three metadata point-gets on a flipped
        # open; the legacy path pays it too and is byte-identical (neither probe
        # creates a CF).
        #
        # The two artifact sets are deliberately kept APART. Migration
        # bookkeeping is the evidence cases 4/5 act on, and only it, so the
        # case-4/case-5 exclusivity above survives. Adoption bookkeeping
        # (``__ttl_adopt_backup__`` / ``__ttl_adopt_pending__``) proves something
        # weaker -- "this build decided the values here are v3.24.0 stamps" --
        # which is no grounds to flip anything but IS grounds to arm the
        # legacy-read guard once case 1 has turned the store legacy again.
        migration_artifacts = ""
        adopt_artifacts = ""
        if class_uses_ttl_stamps:
            migration_artifacts = self._migration_artifacts_at_open()
            adopt_artifacts = self._v3240_adopt_artifacts_at_open()
        # Case 4 applies only to a store that is BOTH unflagged and carrying
        # bookkeeping. Hoisted into a local so the ``elif`` below stays a single
        # readable line.
        repair_candidate = bool(migration_artifacts) and not self.uses_ttl_stamps
        force_flip_candidate = self._ttl_force_flip and not self.uses_ttl_stamps
        # Case 2 candidate: a completed migration whose flip flag is missing.
        # Keyed on ``cfs_at_open`` first so the 99% legacy path (no
        # ``__ttl_system__`` CF) pays nothing beyond the set membership test the
        # corroboration gate above already needed -- no third ``list_cf`` and no
        # extra point-get.
        done_marker_unflagged = (
            class_uses_ttl_stamps
            and not self.uses_ttl_stamps
            and TTL_SYSTEM_CF_NAME in cfs_at_open
            and self._has_local_migration_done_marker()
        )
        # Set True by case 5 below when the flip was INFERRED from a value SAMPLE
        # rather than loaded from disk or instructed. Consulted by the
        # ``_persisted_flipped_at_open`` snapshot further down, which must not
        # treat a sampled inference as durable this-branch evidence.
        #
        # Cases 2 and 3 deliberately leave it False. Case 2's done-marker IS
        # durable this-branch evidence (stronger than the flag it replaces). Case
        # 3 is the operator's explicit instruction, which outranks every
        # inference by construction -- and a forced flip persists
        # ``__ttl_enabled__`` synchronously via ``_stamp_flip_metadata()`` before
        # ``__init__`` returns, so by the time ``complete_recovery`` runs the flag
        # genuinely IS on disk. Treating it as an unpersisted inference is what
        # sent a force-flipped store's own leftover census into BRANCH B, to be
        # re-judged as an ambiguous cold census instead of adopted -- expired,
        # UNINDEXED keys stranded on disk with the lever set and honoured. Both
        # cases therefore route
        # ``complete_recovery`` to BRANCH A, which completes/adopts the census
        # instead of re-judging it as an ambiguous cold census.
        self._ttl_flag_repaired_at_open: bool = False
        if class_uses_ttl_stamps and self._adopt_provisional and self._ttl_rollback:
            # Warm restart of a cold-heuristic-adopted store with the
            # rollback lever set -> restore the originals byte-identical.
            self._rollback_provisional_adopt()
        elif (
            done_marker_unflagged
            and not self._ttl_rollback
            and not self._adopt_provisional
        ):
            # Completed-migration flip repair (case 2). The store carries the
            # durable migration-done marker but no ``__ttl_enabled__`` flag: the
            # completion re-stamped every leftover, produced the marker and
            # dropped its bookkeeping, and the flip was never recorded (or was
            # recorded and later removed). Nothing else claims this shape --
            # ``has_incomplete_ttl_migration`` answers False on a marked store, so
            # an offset-caught-up reopen runs NO recovery pass at all -- and its
            # values are all stamped, so the legacy read path handed
            # ``8B||json`` to the deserializer on the first ``state.get()`` --
            # seconds from partition assignment to death, on every restart.
            #
            # Excluded while ``ttl_rollback`` is set, for the same reason as case
            # 4: that lever is an explicit "keep this store legacy" instruction
            # and re-flipping here would silently undo it on the next restart.
            # Excluded while the store is still provisionally adopted, so this
            # can never demote/short-circuit the corroboration reconciliation
            # above (which owns marker + provisional together and clears the
            # provisional flag itself when it applies).
            self.uses_ttl_stamps = True
            self.get_or_create_column_family(TTL_INDEX_CF_NAME)
            self._stamp_flip_metadata()
            logger.info(
                "Completed legacy-TTL migration found UNFLAGGED at path=%s: the "
                "durable migration-done marker is on disk but __ttl_enabled__ is "
                "not. The marker is produced only at the end of a successful "
                "completion, so every default-CF value here is TTL-stamped; "
                "flipping into TTL mode and persisting the flip. Without this the "
                "store opens in legacy mode and the first state.get() hands a "
                "stamped value to the value deserializer.",
                self._path,
            )
            # The ``__ttl_index__`` CF is LOCAL_ONLY, so a store that lost its
            # flip flag may equally have lost (or never built) its index while the
            # default CF stayed stamped. Rebuild it verbatim from those stamps so
            # the completed records can still expire; a no-op once the index holds
            # one entry, which is the common case here.
            self._rebuild_index_from_default_cf()
        elif class_uses_ttl_stamps and force_flip_candidate:
            # Operator-forced repair (case 3): the lever IS the evidence, so this
            # flips UNCONDITIONALLY -- no value sample, no artifact requirement,
            # no non-empty-CF requirement (see
            # :meth:`_repair_unflagged_stamped_store`, ``forced=True``).
            #
            # ORDERED ABOVE THE ARTIFACT-DRIVEN REPAIR ON PURPOSE, and this
            # ordering is a fix, not a preference. As an ``elif`` chain BELOW
            # case 5 the lever was UNREACHABLE for the very stores it exists to
            # rescue: a store carrying any migration artifact (the replicated
            # ``__ttl_system__`` CF alone is one) made ``repair_candidate`` True,
            # so case 5 claimed it first and could then DECLINE on its own value
            # sample: ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP=1`` set and honoured,
            # the lever's own INFO fired on every partition open, and every
            # replica still died on the first ``state.get()`` -- the operator's
            # explicit instruction overruled by a heuristic sample. An explicit
            # lever must never be silently outvoted by an
            # inference, so it now runs before both inference-based cases and
            # only case 2 (the done-marker, which is durable PROOF rather than an
            # inference) precedes it. ``ttl_rollback`` remains the only exclusion,
            # and rollback + force-flip together already raised in ``__init__``.
            #
            # ``_ttl_flag_repaired_at_open`` is deliberately NOT set here: the
            # forced flip is an instruction plus a synchronously-persisted flag,
            # not a sampled inference, so ``complete_recovery`` must see it as a
            # genuinely persisted flip (see that snapshot below).
            self._repair_unflagged_stamped_store(artifacts="", forced=True)
        elif (
            class_uses_ttl_stamps
            and not self.uses_ttl_stamps
            and self._has_warm_ttl_artifacts()
        ):
            # v3.24.0-preview warm flip (case 4). Sound warm signal without the
            # enabled flag: flip deterministically and persist the flip so the
            # store resumes TTL mode.
            self.uses_ttl_stamps = True
            self.get_or_create_column_family(TTL_INDEX_CF_NAME)
            self._stamp_flip_metadata()
            logger.info(
                "Detected v3.24.0 TTL store at path=%s (local __ttl_index__ / TTL "
                "metadata present, no __ttl_enabled__ flag); resuming TTL mode "
                "deterministically.",
                self._path,
            )
            # A preview detected only via a format/high-water marker
            # may have no (or an empty) local __ttl_index__ while the default CF
            # holds stamped values. Rebuild it verbatim from those stamps so the
            # sweep can expire the records (else they are unindexed and never
            # expire). No-op when the index is already populated.
            self._rebuild_index_from_default_cf()
        elif repair_candidate and not self._ttl_rollback:
            # Interrupted-migration repair (case 5): the last resort, and the only
            # case decided by a value SAMPLE. The store carries this-build
            # migration bookkeeping but lost its ``__ttl_enabled__`` flag, so it
            # would otherwise open in legacy mode over TTL-stamped values and die
            # on the first read. Reached only when nothing stronger claimed it:
            # no done-marker (case 2 -- proof), no operator lever (case 3 --
            # instruction), no v3.24.0 warm signature (case 4). Skipped while the
            # rollback lever is set: that
            # lever is an explicit "keep this store legacy" instruction, and
            # re-flipping here would silently undo the rollback on the very next
            # restart. (An operator who rolled back a genuine TTL store and then
            # needs it flipped again unsets that lever, or sets the force-flip
            # one -- the two together refuse to open.)
            self._ttl_flag_repaired_at_open = self._repair_unflagged_stamped_store(
                artifacts=migration_artifacts, forced=False
            )

        # Arm the legacy-read stamp guard. True only for a store that opened
        # carrying TTL bookkeeping of EITHER kind and is nevertheless legacy once
        # the resolution above is done -- because the repair declined to flip it
        # (its default CF samples neither as uniformly stamped nor as a MIXED
        # half-done migration backed by an interrupted-migration signal, spec
        # §5.2.1), or because the rollback lever asserted legacy intent. The
        # rollback exclusion is what keeps a §5.2.1 store guarded rather than
        # resumed when the operator asked for legacy. Such a store is in an
        # unreconciled state:
        # something put TTL bookkeeping here, nothing recorded a flip. The read
        # path therefore refuses to hand a still-live stamp-decoding
        # ``default``-CF value to the value deserializer and raises an actionable
        # :class:`StateMigrationError` naming the force-flip lever instead of
        # crash-looping inside ``orjson``.
        #
        # BOTH artifact sets arm it, and the adoption set is why: the migration
        # set alone missed case 1 entirely. A rollback turns a flipped store
        # legacy while deliberately leaving its untouched adopted originals
        # byte-identical, and for a GENUINE v3.24.0 store those bytes are still
        # stamped -- exactly the state this guard is for -- yet a
        # provisionally-adopted store carries adoption bookkeeping and, on the
        # cold-heuristic path, no migration bookkeeping at all (the census CF is
        # drained and dropped by the adoption). Keying only on the migration set
        # left the rolled-back store unguarded and reproduced the deserializer
        # crash on the very lever meant to be the way out.
        #
        # Recomputed HERE, after the resolution, not reused from
        # ``repair_candidate``, because ``uses_ttl_stamps`` is what case 1 changes.
        #
        # Snapshot-at-open, NOT a live re-probe -- the same reasoning as the
        # ledger / in-progress snapshots below. Every cold-restore replay CREATES
        # the pending-census CF mid-session, so a live probe would arm the guard
        # under a store's own feet and start raising on reads it served fine
        # moments earlier. A store with no TTL bookkeeping at open (the 99% legacy
        # case) leaves this False and its read path byte-identical.
        #
        # RESIDUAL, accepted: the arming is only as durable as the bookkeeping.
        # A rollback deletes the adoption artifacts it acted on, so the SECOND
        # restart after a rollback of a genuine v3.24.0 store has no evidence
        # left, opens legacy over stamped values and crashes in the deserializer
        # again. That is the state ``TTL_FORCE_FLIP_ENV_VAR`` documents and exists
        # for; the first restart's named error is what points the operator at it.
        unreconciled_artifacts = ", ".join(
            found for found in (migration_artifacts, adopt_artifacts) if found
        )
        self._ttl_stamped_reads_unflagged: bool = (
            bool(unreconciled_artifacts) and not self.uses_ttl_stamps
        )
        if self._ttl_stamped_reads_unflagged:
            # INFO, not WARNING: arming is expected for a genuine legacy store
            # whose 8-byte dedup values merely LOOK like stamps, and on such a
            # store the guard never fires (a bare 8-byte value is not stamp
            # evidence). The loud paths are the ones that know more -- the
            # declined repair in :meth:`_repair_unflagged_stamped_store` and the
            # read-time refusal in ``RocksDBPartitionTransaction._get_bytes`` --
            # which both WARN.
            logger.info(
                "State store at path=%s opened in LEGACY mode while carrying TTL "
                "bookkeeping (%s); armed the legacy-read stamp guard. A "
                "default-CF value that is a LIVE TTL stamp (in-window expiry AND "
                "a non-empty payload) now raises StateMigrationError naming %s "
                "instead of reaching the value deserializer; every other value "
                "reads back byte-identical.",
                self._path,
                unreconciled_artifacts,
                TTL_FORCE_FLIP_ENV_VAR,
            )

        # Remember whether the partition is
        # flipped on disk at open time (post warm/rollback resolution), before any
        # changelog replay could set the runtime flag. ``complete_recovery`` uses
        # this to treat an offset-caught-up restart (no stamped record replayed this
        # session, so ``_recovery_saw_stamped`` stays False) of an already-flipped
        # store as saw-stamped-equivalent: its ``__ttl_backfill_pending__`` census is
        # genuine leftovers, not orphans, so it must be COMPLETED rather than
        # discarded. An un-flipped (pure-legacy) store keeps ``False`` and still
        # discards an orphan census.
        #
        # A flip inferred by the SAMPLE-GATED repair (case 5 above) deliberately
        # does NOT count, and that holds for BOTH of its sub-cases:
        #  - a UNANIMOUS sample proves "these bytes are stamped", never "this
        #    store was mid legacy->TTL migration";
        #  - a MIXED sample plus an interrupted-migration signal
        #    does prove the store is mid-migration, but its census is HALF-
        #    STAMPED by construction — and BRANCH A's wrap-once completion would
        #    double-stamp the already-stamped half. Where the ledger survives,
        #    ``complete_recovery`` resumes off the ledger ABOVE the BRANCH A/B
        #    split anyway, so this snapshot never gets a say there.
        # Either way, with this False the census is re-judged from its own bytes
        # by BRANCH B's survey, which additionally requires FULL default-CF
        # coverage before it flips read semantics store-wide and adopts the
        # census VERBATIM (backup + sweep-guard, no re-wrap). The residual is
        # accepted and bounded: a repaired store whose census holds genuine
        # un-stamped leftovers has them discarded rather than stamped, so they
        # stay readable (the fail-safe read path returns an un-stamped value
        # raw) and never-expiring instead of being corrupted.
        # Non-destructive beats complete.
        #
        # Cases 2 and 3 DO count, and neither is an inference:
        #  - the done-marker (case 2) is durable proof that a legacy->TTL
        #    migration ran here to completion, strictly more than the flag it
        #    stands in for. Counting it is also what a marked store needs —
        #    BRANCH A reads an empty census as "fully migrated" and returns,
        #    whereas BRANCH B would re-survey it as an ambiguous cold census;
        #  - the force-flip lever (case 3) is an explicit operator instruction,
        #    and its flip is PERSISTED synchronously inside ``__init__``, so the
        #    flag is durably on disk before any replay begins. Excluding it sent
        #    a force-flipped store's own leftover census into BRANCH B, where it
        #    was quarantined as an ambiguous cold census — expired, unindexed,
        #    never-swept keys with the lever set and honoured. BRANCH A instead
        #    adopts that census
        #    verbatim and rebuilds its index, which is what the lever asked for.
        #    The double-wrap hazard that used to argue against counting a forced
        #    flip is closed at the BRANCH A gate itself: with no header-true
        #    cohort replayed this session it adopts verbatim instead of honouring
        #    ``legacy_records_ttl``'s wrap-once (see that gate).
        self._persisted_flipped_at_open: bool = (
            self.uses_ttl_stamps and not self._ttl_flag_repaired_at_open
        )

        if self.uses_ttl_stamps:
            # Already-flipped (or just warm-flipped) store: validate/upgrade the
            # on-disk format and warm up the TTL bookkeeping (high-water, index CF).
            # For legacy stores (the 99% case) we skip every line of this block — no
            # extra CF is created, no extra metadata read happens beyond the single
            # ``__ttl_enabled__`` probe above.
            self._enforce_format_version()
            self._load_high_water()
            # Pre-create the index CF so writes never race a CF creation.
            self.get_or_create_column_family(TTL_INDEX_CF_NAME)
            # Drop any dead live-backfill bookkeeping left by the migration that
            # flipped this store (one-time; no-op once cleaned).
            self._cleanup_completed_backfill_bookkeeping()

        # Snapshot ONCE, at the end of ``__init__`` and
        # AFTER the open-time ``_cleanup_completed_backfill_bookkeeping`` above,
        # whether this partition opened with a non-empty live-backfill ledger —
        # ONE HALF of the interrupted-live-backfill signature (the other half is
        # the ``__ttl_backfill_in_progress__`` marker snapshotted just below, which
        # covers the first-chunk window where no chunk committed and this ledger is
        # therefore still empty). Consulted by
        # :meth:`recover_from_changelog_message` to ledger a replayed crash-window
        # chunk so the resume census cannot double-wrap it.
        #
        # The ``__ttl_backfill_stamped__`` CF is a ``LOCAL_ONLY_CFS`` member (never
        # produced to the changelog), so a fresh-volume COLD restore always opens
        # with the CF absent → snapshot False → replay ledgers nothing → the
        # adopt / survivor-derived / offset-skip cold-restore paths are byte-for-byte
        # unchanged. Only an interrupted LIVE backfill (whose earlier chunks wrote
        # real ledger entries on this same volume) opens with the CF non-empty →
        # snapshot True. The ledger probe is read-only (an absent ledger CF is
        # treated as empty and is never created by the probe); the
        # ``list_column_families()`` guard just short-circuits the call — the
        # same ``list_cf`` call the cleanup paths already make.
        # Snapshot-at-open (not a live re-probe)
        # is deliberate: a live probe is self-fulfilling — the first ledgered
        # record would make every subsequent one ledger too, re-introducing the
        # cold-restore false positive the gate exists to prevent.
        self._ledger_nonempty_at_open: bool = (
            TTL_BACKFILL_STAMPED_CF_NAME in self.list_column_families()
            and self._live_backfill_ledger_has_any()
        )

        # Snapshot the durable ``__ttl_backfill_in_progress__`` marker at open —
        # the SECOND half of the interrupted-live-backfill signature, and the only
        # half that exists when the crash landed inside the FIRST chunk's
        # produce→commit window: nothing committed locally there, so the ledger
        # above is still EMPTY while that chunk is already durable on the
        # changelog. Consulted alongside ``_ledger_nonempty_at_open`` by
        # :meth:`recover_from_changelog_message` to ledger the replayed
        # crash-window records, which is what lets the ledger-driven resume in
        # :meth:`complete_recovery` fire at all — and what stops it re-wrapping
        # the records that just replayed.
        #
        # The marker lives in ``__metadata__`` (a ``LOCAL_ONLY_CFS`` member, never
        # produced to the changelog), so a fresh-volume COLD restore always opens
        # without it → snapshot False → replay ledgers nothing → the adopt /
        # survivor-derived / offset-skip cold-restore paths are byte-for-byte
        # unchanged. Only a live backfill that ran on THIS volume and never
        # finished leaves it set. Snapshot-at-open (not a live re-probe) mirrors
        # the ledger snapshot above and is taken AFTER the open-time
        # ``_cleanup_completed_backfill_bookkeeping``, which clears the marker on a
        # genuinely-completed migration.
        self._backfill_in_progress_at_open: bool = (
            class_uses_ttl_stamps and self._backfill_in_progress()
        )

        # Snapshot whether the durable migration done-marker
        # is already local at open (a warm restart of a fully-migrated store). When
        # True, changelog replay skips the pending-CF census entirely — the marker
        # means the migration is complete, so ``complete_recovery`` would discard
        # any censused entries anyway. The marker probe is read-only (an absent
        # ``__ttl_system__`` CF means no marker, never created by the probe); the
        # ``list_column_families()`` guard just short-circuits the call (parity
        # with the ledger snapshot above).
        # A fresh-volume COLD restore opens with the CF absent → False and
        # relies on the ``_recovery_saw_migration_done`` replay latch instead.
        self._migration_done_at_open: bool = (
            type(self).uses_ttl_stamps
            and TTL_SYSTEM_CF_NAME in self.list_column_families()
            and self._has_local_migration_done_marker()
        )

    @property
    def high_water_ms(self) -> Optional[int]:
        """
        Highest record event-time observed by any transaction on this
        partition since the process started, or ``None`` for cold start.
        """
        return self._high_water_ms

    @property
    def max_evictions_per_flush(self) -> int:
        """Cap on per-flush sweep evictions."""
        return self._max_evictions_per_flush

    @property
    def legacy_records_ttl(self) -> Optional[timedelta]:
        """
        Opt-in TTL applied to pre-existing un-stamped records when TTL is
        enabled on a populated legacy store. ``None`` = reject on populated
        store (default); a positive ``timedelta`` = backfill in place.
        """
        return self._legacy_records_ttl

    @property
    def legacy_backfill_chunk_size(self) -> int:
        """Number of records re-stamped per write-batch during the backfill."""
        return self._legacy_backfill_chunk_size

    @property
    def ttl_changelog_tombstones(self) -> bool:
        """
        Whether TTL evictions are produced to the changelog as tombstones
        (default ``True``) or kept local-only (``False`` — the pre-change sweep).
        Consulted by the transaction layer at prepare-time to decide the sweep
        path (see :meth:`sweep_expired_into_cache`).
        """
        return self._ttl_changelog_tombstones

    def advance_high_water(self, timestamp: Optional[int]) -> None:
        """
        Advance the partition's high-water mark monotonically. Called by the
        transaction layer on every TTL-aware ``set`` / ``get`` that carries a
        timestamp. Late-arriving timestamps never roll the high-water back.
        """
        if timestamp is None:
            return
        if timestamp < 0:
            # A negative timestamp (Kafka NO_TIMESTAMP = -1
            # or a pre-epoch event-time) never represents a real event-time
            # position, so it must not advance — or establish — the high-water.
            # Left unguarded it set a negative high-water that int_to_bytes (an
            # unsigned >Q packer) then failed to persist with a raw struct.error.
            return
        if timestamp >= _MAX_PLAUSIBLE_STAMP_MS:
            # An implausibly large event-time (e.g. a ns/µs
            # timestamp fed where epoch-ms is expected) must not poison the shared
            # high-water clock that drives the read-expiry filter AND the
            # destructive sweep (``now_ms = self._high_water_ms``). Symmetric with
            # the write-side reject in ``transaction.py::_compute_stamp``; IGNORE
            # (do not advance) rather than raise — matching the negative-timestamp
            # guard above — so a stray read / no-ttl write can neither crash nor
            # mass-evict every other still-valid record. Real event-times (~1.7e12)
            # are far below the 1e15 cap, so valid data is unaffected.
            if not self._high_water_warned:
                logger.warning(
                    "Ignoring implausibly large event-time timestamp %d (>= %d) "
                    "for the TTL high-water at path=%s; advancing it would poison "
                    "the read-expiry filter and the sweep. Check for a mis-scaled "
                    "(nanosecond/microsecond) timestamp on a state read/write.",
                    timestamp,
                    _MAX_PLAUSIBLE_STAMP_MS,
                    self._path,
                )
                self._high_water_warned = True
            return
        if self._high_water_ms is None or timestamp > self._high_water_ms:
            self._high_water_ms = timestamp

    def _now_ms(self) -> int:
        """
        Current wallclock time in epoch milliseconds. Isolated behind a method
        purely as a test seam so changelog-recovery determinism cases can
        inject a fixed ``now`` without sleeping.
        """
        return int(time.time() * 1000)

    def recover_from_changelog_message(
        self,
        key: bytes,
        value: Optional[bytes],
        cf_name: str,
        offset: int,
        ttl_stamped: bool = False,
    ):
        cf_handle = self.get_column_family_handle(cf_name)
        batch = WriteBatch(raw_mode=True)

        # Done-flag consumption. The replicated ``__ttl_system__``
        # CF carries a single reserved marker produced LAST when a migration
        # completes — base ``_prepare`` orders the system CF after all others on
        # the live flip path, and the recovery-completion / backfill paths sequence
        # the marker produce after the last stamped record. Seeing it means the
        # source store was definitively
        # TTL-enabled AND fully migrated: latch it so ``complete_recovery`` flips,
        # discards any pending census, and NEVER re-runs the backfill (idempotent
        # "never redo"). This is the clean structural signal that closes the
        # stock-v3.24.0 mis-classification class for every store written after the
        # marker landed. The marker record itself still lands verbatim in the
        # local ``__ttl_system__`` CF below (replicated redundancy for warm opens).
        # Gated on the class-level flag so windowed/timestamped opt-outs ignore it.
        if (
            type(self).uses_ttl_stamps
            and cf_name == TTL_SYSTEM_CF_NAME
            and key == TTL_MIGRATION_DONE_KEY
        ):
            self._recovery_saw_migration_done = True
            # FLIP AT THE MOMENT THE MARKER IS SEEN, not at the end of recovery.
            # The marker is a ``__ttl_system__`` record, so the header-true
            # flip-discovery below (keyed on ``cf_name == "default"``) cannot
            # claim it, and until this branch existed the marker was written
            # verbatim into the local ``__ttl_system__`` CF of a store still
            # flagged LEGACY. That leaves "done-marker on disk, no
            # ``__ttl_enabled__``" the moment this batch commits — and everything
            # downstream that would have fixed it can be missed: the
            # end-of-recovery flip in :meth:`complete_recovery` never runs if the
            # recovery loop dies or the partition is revoked first, and a
            # reassigned/warm partition that is already caught up runs no recovery
            # pass at all. That is how a store crash-loops on a PLAIN WARM
            # RESTART: the completion's marker is replicated down the changelog,
            # every warm copy of the store replays it while legacy, and the first
            # ``state.get()`` hands a stamped value to the value deserializer.
            #
            # Flipping here makes the marker self-sufficient: the flag is
            # persisted in its own immediate durable write BEFORE the marker
            # record's own batch is committed below, so no crash point can leave
            # the marker on disk without the flag. Safe for the rest of the
            # replay: the marker is produced LAST by every path that produces it,
            # so any record after it is a later-container LIVE record, which is
            # header-true and belongs on the stamped path anyway (before this it
            # landed verbatim with no index entry and could never expire).
            #
            # No ``__ttl_index__`` rebuild here, deliberately: this runs PER
            # RECORD, and a full default-CF scan on the marker would be an
            # unbounded cost inside the replay loop. Any already-on-disk stamped
            # value that this volume never indexed therefore stays unindexed and
            # never expires until it is overwritten — an over-KEEP, never a
            # delete, and the residual the codebase already prefers. The
            # index-rebuilding owners are unchanged and cover the realistic
            # shapes: :meth:`complete_recovery`'s done-marker branch rebuilds
            # from an all-stamped census, and the open-time cases rebuild from
            # the default CF.
            if not self.uses_ttl_stamps:
                self.uses_ttl_stamps = True
                self.get_or_create_column_family(TTL_INDEX_CF_NAME)
                self._stamp_flip_metadata()
                logger.info(
                    "Recovery: migration-done marker replayed at path=%s; the "
                    "source store completed its legacy-TTL migration, so "
                    "flipping this partition into TTL mode and persisting the "
                    "flip now (the marker must never sit on disk without "
                    "__ttl_enabled__).",
                    self._path,
                )

        # Recovery flip-discovery.
        #
        # The ``__ttl_enabled__`` key lives in the metadata CF, which is in
        # ``LOCAL_ONLY_CFS`` and therefore never produced to the changelog
        # topic — so a cold-restore recovery cannot read the flag from a
        # changelog message. Instead, every stamped ``default``-CF record
        # produced while the source partition was in TTL mode carries the
        # out-of-band ``__ttl_stamped__`` header (set in the base ``_prepare``),
        # surfaced here as ``ttl_stamped``. On the first header-true default-CF
        # record we flip this recovery partition into TTL mode and latch for the
        # rest of the session. This REPLACES the old value-content heuristic
        # (``_looks_like_stamped_value``), which false-positived on legacy 8-byte
        # epoch-ms values and dropped them. Header absent → the
        # record is legacy / un-stamped and replays verbatim below, so a purely
        # legacy changelog never latches (the requirement that a purely legacy
        # changelog stays legacy).
        if (
            type(self).uses_ttl_stamps
            and not self.uses_ttl_stamps
            and cf_name == "default"
            and ttl_stamped
        ):
            logger.info(
                "Recovery: __ttl_stamped__ header on default-CF replay; flipping "
                "partition path=%s into TTL mode for the rest of recovery.",
                self._path,
            )
            self.uses_ttl_stamps = True
            self.get_or_create_column_family(TTL_INDEX_CF_NAME)
            # Stamp the on-disk format-version + flag now so a subsequent
            # process restart picks up TTL mode at open time.
            self._stamp_flip_metadata()

        # Incomplete-migration detection / census. The
        # stamped-vs-legacy decision is per-record on the ``ttl_stamped`` header,
        # NOT on the latched ``uses_ttl_stamps`` flag: a MIXED changelog replays
        # header-absent legacy records AFTER the partition has flipped, and those
        # must still land verbatim (never re-wrapped) and be censused into
        # ``__ttl_backfill_pending__`` for the completion backfill. The pending
        # bookkeeping rides the SAME WriteBatch as the default-CF write so it is
        # atomic with the replay.
        if (
            type(self).uses_ttl_stamps
            and cf_name == "default"
            and not (self._migration_done_at_open or self._recovery_saw_migration_done)
        ):
            # Once the migration done-marker is known — local at open (warm
            # restart) or latched the moment the marker record replays (produced
            # last, so it arrives after every record it certifies) —
            # stop censusing pending-CF entries. ``complete_recovery`` discards /
            # no-ops the census in that case, so the entries would be dropped
            # anyway; skipping avoids the wasted per-record census writes. The
            # gate's else-branch (no marker) is unchanged → byte-identical
            # classification for stores without the marker.
            pending_handle = self.get_column_family_handle(TTL_BACKFILL_PENDING_CF_NAME)
            if ttl_stamped:
                # A header-true default-CF record. Mark that the partition
                # replayed at least one stamped record (the MIXED-detection
                # half) and drop any earlier legacy census entry for this key —
                # a later stamped write supersedes it (compaction ordering).
                self._recovery_saw_stamped = True
                batch.delete(key, pending_handle)
                if self._ledger_nonempty_at_open or self._backfill_in_progress_at_open:
                    # This partition opened carrying the
                    # interrupted-live-backfill signature: a non-empty
                    # ``__ttl_backfill_stamped__`` ledger, OR the durable
                    # ``__ttl_backfill_in_progress__`` marker that a live
                    # :meth:`backfill_legacy_records` arms before its first
                    # chunk's produce.
                    # A crash between a chunk's changelog flush-confirm and its
                    # local write leaves that chunk on the changelog but absent
                    # from the ledger — so replaying it here would otherwise leave
                    # the census invariant (``on-disk − staged − ledger``) broken
                    # and the resume would re-census and DOUBLE-WRAP the (now
                    # already-stamped) key. The MARKER term is what covers the
                    # FIRST chunk's window specifically, where the ledger is still
                    # EMPTY because no chunk ever committed locally: ledgering the
                    # replayed keys here is what makes :meth:`complete_recovery`'s
                    # ledger-driven resume branch fire for that window, and drives
                    # it over the correct (not-yet-stamped) complement.
                    # Ledger the replayed key in the SAME
                    # WriteBatch as the value apply + index rebuild + offset
                    # advance (committed at the end of this method), restoring the
                    # invariant atomically. Idempotent (re-ledgering an existing
                    # member is a no-op put); never inspects value content. Both
                    # terms are LOCAL_ONLY facts about THIS volume, so a cold
                    # restore on a fresh volume has neither → gate False → skipped
                    # entirely.
                    batch.put(
                        key,
                        b"",
                        self.get_column_family_handle(TTL_BACKFILL_STAMPED_CF_NAME),
                    )
            elif value is not None:
                # A header-absent (legacy) default-CF record. Census the key as a
                # leftover-legacy candidate; it lands verbatim below.
                batch.put(key, b"", pending_handle)
            else:
                # A header-absent TOMBSTONE. The verbatim replay below deletes
                # the key from the default CF, so any earlier census entry for
                # it must be removed too (symmetric with the stamped-supersession
                # delete above, riding the same atomic WriteBatch). Invariant:
                # the pending census tracks only keys LIVE in the default CF —
                # a censused-but-deleted key would fail the store-wide adoption
                # quorum (``_all_pending_values_are_stamped`` point-gets every
                # censused key and fails on the first missing value), blocking
                # auto-adopt for an otherwise fully-censused v3.24.0 store.
                batch.delete(key, pending_handle)

        if not self.uses_ttl_stamps:
            # Legacy / non-TTL partitions: replay the raw payload verbatim.
            # Identical to v3.23.6 behavior — no stamp wrapping, no index
            # rebuild, no recovery filter.
            if value is None:
                batch.delete(key, cf_handle)
            else:
                batch.put(key, value, cf_handle)
            self._update_changelog_offset(batch=batch, offset=offset)
            self._write(batch)
            return

        if cf_name in LOCAL_ONLY_CFS:
            # Local-only CFs should never appear on the changelog topic, but
            # if a bogus message arrives, ignore the payload and just roll
            # the offset forward.
            self._update_changelog_offset(batch=batch, offset=offset)
            self._write(batch)
            return

        # Only the user-facing "default" CF carries stamped values. Any other
        # CF (metadata, global counter, etc.) is replayed verbatim.
        is_main_cf = cf_name == "default"

        if value is None:
            batch.delete(key, cf_handle)
        elif is_main_cf and not ttl_stamped:
            # Header-absent default-CF record replayed on a (now-)flipped
            # partition — a leftover legacy record of an interrupted migration
            # (MIXED changelog). It MUST land verbatim (no stamp wrap, no
            # index entry, no recovery-drop filter): its key was just censused
            # into the pending CF and the completion backfill
            # (:meth:`complete_recovery`) will stamp it at end of recovery.
            # Routing here on the per-record header — not on the latched flag —
            # is what keeps the leftover legacy records intact.
            batch.put(key, value, cf_handle)
        elif is_main_cf:
            stamped, stamp = self._normalize_replay_value(value)
            # Judge expiry against the EVENT-TIME frontier — the partition's
            # persisted high-water snapshotted ONCE before replay — using the
            # exact clock and condition the live read filter uses
            # (``transaction.py``: drop iff ``high_water_ms is not None and
            # stamp <= high_water_ms``). Judging by event-time matters: the old
            # wallclock drop deleted records whose event-time expiry stamp was
            # behind wallclock even though the live filter (event-time) would
            # keep them, mass-deleting a lagging store's dedup set on cold
            # restore.
            #   - WARM restore: the frontier is the loaded persisted high-water;
            #     a record at/below it would also be hidden by the live read and
            #     reclaimed by the sweep, so dropping it here is consistent and
            #     bounds memory.
            #   - COLD restore / store that flips mid-replay: high-water is
            #     ``None`` -> frontier ``None`` -> NOTHING is dropped, identical
            #     to the live filter; genuinely-expired records are reclaimed by
            #     the first post-recovery sweep once live events advance
            #     high-water past their stamps.
            # The frontier is FROZEN for the session (replay never advances
            # high-water) and captured via a distinct latch (``None`` is a valid
            # frontier), so it can never ratchet up from the replayed stamps (the
            # collapse the old ``recovery_now = high_water`` per-record clock
            # caused). ``_recovery_now_ms`` is still captured here, UNCHANGED, for
            # the migration-completion / adoption / heuristic wallclock consumers;
            # it no longer drives the replay drop. Sentinel-stamped entries are
            # never compared and always survive.
            expired = False
            if stamp != SENTINEL_NEVER:
                if self._recovery_now_ms is None:
                    self._recovery_now_ms = self._now_ms()
                if not self._recovery_frontier_captured:
                    self._recovery_frontier_ms = self._high_water_ms
                    self._recovery_frontier_captured = True
                frontier = self._recovery_frontier_ms
                expired = frontier is not None and stamp <= frontier
            if expired:
                # Already-expired against the event-time frontier (matches the
                # live read filter; latest-record-wins). A compacted changelog
                # can carry several
                # pre-compaction copies of one key; an OLDER copy of ``key``
                # replayed earlier this session (a verbatim header-absent legacy
                # value, or an older unexpired stamped copy) may already sit in
                # the main CF. Skipping (the old bare ``pass``) let that stale
                # copy survive — and in the MIXED shape its pending census entry
                # was just deleted above, so ``complete_recovery`` could never
                # repair it, resurrecting the expired record as a never-expiring
                # unswept legacy value. Explicitly DELETE the key so this newest
                # (expired) copy supersedes any older survivor; the index write
                # is still skipped (a dropped entry indexes nothing). We do NOT
                # try to delete an older copy's __ttl_index__ pointer — its stamp
                # is unknown here; the sweep's ghost/orphan handling GCs any index
                # entry whose main-CF key is gone (see _run_sweep).
                batch.delete(key, cf_handle)
                self._recovery_expired_drops += 1
            else:
                batch.put(key, stamped, cf_handle)
                if stamp != SENTINEL_NEVER:
                    index_handle = self.get_column_family_handle(TTL_INDEX_CF_NAME)
                    batch.put(encode_index_key(stamp, key), b"", index_handle)
                    # This is a surviving (future, non-sentinel) stamp on
                    # a header-true record — a candidate source for the leftover
                    # completion expiry when config is absent. Track the max.
                    if (
                        self._recovery_max_survivor_expiry_ms is None
                        or stamp > self._recovery_max_survivor_expiry_ms
                    ):
                        self._recovery_max_survivor_expiry_ms = stamp
        else:
            batch.put(key, value, cf_handle)

        self._update_changelog_offset(batch=batch, offset=offset)
        self._write(batch)

    def complete_recovery(self) -> None:
        """
        Recovery-finalize hook. Called once by the recovery manager
        after this partition has replayed its changelog up to the high-watermark
        and before it is handed to live processing.

        Completes an **interrupted legacy-TTL migration**. During replay a MIXED
        changelog (some ``__ttl_stamped__``-header records + some header-absent
        legacy records) flips the partition into TTL mode on the first stamped
        record (so ``_recovery_saw_stamped`` is True) and lands the leftover
        legacy records verbatim while censusing their keys into
        ``__ttl_backfill_pending__``. Those leftovers are otherwise stranded as
        never-expiring forever (the live ``ttl=`` write sees an already-flipped
        partition and the backfill gate short-circuits).

        Trigger:

        - if there is no this-branch evidence at all (no header-true record
          replayed AND the store was not already flipped on disk at open) →
          BRANCH B, the cold classification. A census that is 100% TTL stamps
          under :func:`_stamp_evidence_for` and covers the whole default CF is
          provisionally ADOPTED (values verbatim, index rebuilt from their own
          stamps, backup + sweep guard) — including a census whose every stamp
          has already expired. A census holding bare 8-byte values, or one that
          covers only part of the default CF, is quarantined; anything less than
          100% stamped is genuine legacy and its orphan census is discarded, so
          the live first-``ttl=``-write backfill owns that store. Adoption must
          NOT be left to that backfill: it wraps whole values, and wrapping an
          already-stamped one double-stamps it.
        - if the pending CF is empty AND no live backfill is durably marked in
          flight (``__ttl_backfill_in_progress__`` absent) → all-stamped /
          fully-migrated; nothing to complete beyond recording the done-marker.
          With that marker still armed the empty census proves nothing (a crash in
          the first backfill chunk's produce→commit window censuses nothing at
          all), so the done-marker is NOT latched — see the guard on that branch.
        - else (stamped seen AND pending non-empty) → incomplete migration;
          **auto-finish** (revised from the removed reject):
          chunk-backfill exactly the pending keys, stamping each with a uniform
          ``expires_at_ms``, writing the ``__ttl_index__`` entry, producing a
          header-bearing stamped record to the changelog, and deleting the key
          from the pending CF as the chunk commits (the delete IS the durable
          progress cursor). The uniform expiry is:
            - ``legacy_records_ttl`` set → ``max(self._recovery_now_ms +
              _ttl_to_ms(legacy_records_ttl), survivor_evidence)``: the LATER of
              the two fully-formed EXPIRIES — the configured
              wallclock-at-rebuild window, and the surviving cohort's own latest
              expiry (``_recovery_max_survivor_expiry_ms``, else
              ``_max_index_stamp_ms()``). The cohort term is already an expiry,
              so it is compared, never used as a base to add the ttl to. This
              enforces cohort uniformity: the sweep and the read filter judge the
              leftovers on ``_high_water_ms`` — event time, which replay never
              advances — so a wallclock-only expiry lets an event-ahead store
              sweep them while their stamped cohort-mates live on;
            - ``legacy_records_ttl`` absent → the survivor-derived expiry
              ``self._recovery_max_survivor_expiry_ms`` (a future stamp shared
              with the leftovers' backfill cohort), or ``SENTINEL_NEVER`` +
              a WARN in the degenerate all-expired case (no surviving future
              stamp). This replaces the removed config-absent reject — a rebuilt
              node cannot know the original flip ttl (it lived in a LOCAL_ONLY_CF
              never on the changelog), so it derives a safe finite value from the
              replayed cohort instead of erroring.

        Un-gated by the live flip flag (the partition is already flipped). Idempotent
        and convergent across interrupts: an interrupted run leaves the still-pending
        keys in the CF; the next cold restore rebuilds pending from the (now-more-
        stamped) changelog and resumes over exactly the remainder.
        """
        if self._recovery_expired_drops > 0:
            # Make the event-time-frontier replay drops observable — ONE
            # aggregate INFO per partition per recovery (no per-record logging).
            # Emitted at the once-per-recovery finalize seam before any early
            # return; a non-zero count implies the partition flipped, so no
            # early-return branch below can skip a non-zero log. A cold restore
            # has frontier None and 0 drops, so this does not fire there.
            logger.info(
                "Recovery at path=%s dropped %d already-expired stamped record(s) "
                "during changelog replay (expired against the recovery event-time "
                "frontier high_water=%d ms; matches the live read filter).",
                self._path,
                self._recovery_expired_drops,
                self._recovery_frontier_ms or 0,
            )
        if self._recovery_double_wrap_unwrapped > 0:
            # ONE aggregate WARNING per partition per recovery for the
            # double-wrap repair (:meth:`_normalize_replay_value`). WARN rather
            # than INFO: the changelog itself is poisoned and stays poisoned, so
            # an operator should know the topic carries records this build had to
            # repair on the way in.
            logger.warning(
                "Recovery at path=%s repaired %d DOUBLE-STAMPED record(s) during "
                "changelog replay: their payload was itself a TTL stamp "
                "(outer_stamp||inner_stamp||payload), the signature of an earlier "
                "build's live backfill re-stamping already-stamped v3.24.0 values "
                "and producing them to the changelog. The outer stamp was stripped "
                "once and the record landed with its ORIGINAL expiry, so reads "
                "return the real payload instead of raising a serialization error. "
                "The changelog records themselves are unchanged (nothing is "
                "produced back); every rebuild of this consumer group repairs them "
                "again on the way in.",
                self._path,
                self._recovery_double_wrap_unwrapped,
            )
        if not type(self).uses_ttl_stamps:
            # A subclass opted out (windowed / timestamped): the class-level
            # census gate never fired, so there is nothing to complete or clean.
            return
        if self._recovery_saw_migration_done:
            # Durable done-flag present: the source store was
            # definitively TTL-enabled and its backfill completed, so the
            # migration is NEVER redone. Ensure the partition is flipped (the
            # marker can outlive, via compaction, the stamped records that would
            # otherwise flip it), discard any pending census, and run no
            # backfill/completion. This is the "survives reconstruction"
            # guarantee for post-marker stores.
            if not self.uses_ttl_stamps:
                self.uses_ttl_stamps = True
                self.get_or_create_column_family(TTL_INDEX_CF_NAME)
                self._stamp_flip_metadata()
            # Done-marker index rebuild: a cold restore of a CORROBORATED
            # cold-adopted store replays the header-absent adopted records (they
            # were never re-produced as header-true) plus the replicated done-marker.
            # Their ``__ttl_index__`` is LOCAL_ONLY and does not survive a fresh
            # volume, so rebuild it verbatim from the still-censused all-stamped
            # records before discarding the census — else the adopted records would
            # never expire. Self-distinguishing: a completed legacy->TTL migration
            # drains its census to empty on replay, so the gate is False there (and
            # a partial / non-stamp census is likewise skipped), leaving that path
            # byte-identical.
            if self._all_pending_values_are_stamped():
                self._rebuild_index_from_stamped_census()
            # This is the only census-discard path that was otherwise silent.
            # Log a sibling-consistent INFO with the discarded count before the
            # drop (unconditionally — count 0 is a useful "nothing to discard"
            # signal, matching the other discard paths that log even at 0).
            logger.info(
                "Recovery at path=%s: durable migration done-marker present; "
                "discarding %d orphan pending-census entry(ies) (store fully "
                "migrated, no completion needed).",
                self._path,
                self._count_backfill_pending(),
            )
            self._discard_backfill_pending()
            return
        if self.uses_ttl_stamps and self._live_backfill_ledger_has_any():
            # Warm-restart resume — evaluated immediately AFTER the
            # done-flag short-circuit and BEFORE the all-stamped byte gate
            # below (definitive ledger evidence beats the byte
            # heuristic). The store is flipped and holds a non-empty
            # ``__ttl_backfill_stamped__`` ledger with NO done-marker (the
            # done-marker case already returned above): the exact signature of an
            # in-place live :meth:`backfill_legacy_records` that was interrupted
            # and then flipped via changelog replay on a warm restart, leaving
            # un-stamped legacy leftovers below the replayed offset range that were
            # never censused. Resume the
            # backfill over the ledger complement and finish the migration.
            #
            # The ledger reaches here two ways, and the complement is the correct
            # key set for both: chunks that COMMITTED locally ledgered themselves,
            # and — when the crash landed in a chunk's produce→commit window, up to
            # and including the FIRST chunk (nothing committed, ledger empty at
            # open) — :meth:`recover_from_changelog_message` ledgered the replayed
            # crash-window records under the ``__ttl_backfill_in_progress__``
            # marker. Either way every already-stamped key is a ledger member and
            # is excluded from the resumed census, so nothing is double-wrapped.
            #
            # Ordered ABOVE the all-stamped gate on purpose: a warm restart
            # re-replays the stored
            # offset INCLUSIVELY, so one boundary header-absent legacy record can
            # be re-censused into ``__ttl_backfill_pending__`` even while the ledger
            # is non-empty — the ledger and the pending census are NOT mutually
            # exclusive on a warm restart. If that lone orphan's value happened to
            # byte-decode as a plausible stamp, the all-stamped gate below would
            # fire first
            # and permanently strand the interrupted backfill (CRITICAL + discard,
            # no resume, ledger kept → re-strands on every restart). This resume
            # branch
            # cannot hijack a cold-restore census case: the ledger is a LOCAL_ONLY
            # CF, absent on a fresh volume (where adopt / survivor-derived live),
            # so a
            # non-empty ledger only ever means a live backfill ran on THIS volume.
            self._resume_interrupted_live_backfill()
            return
        # Discriminate an interrupted THIS-BRANCH
        # completion from opt-in v3.24.0 adoption using the flip latches plus the
        # store-level stamp evidence. Per-record byte routing stays banned.
        if not (self._recovery_saw_stamped or self._persisted_flipped_at_open):
            # BRANCH B — no this-branch evidence: the store is genuinely unflipped,
            # so it is pure-legacy (v3.23.6) OR a stock v3.24.0 cold restore. The
            # v3.24.0-stamp adoption is AUTOMATIC and REVERSIBLE: a 100%-stamped
            # census (:func:`_stamp_evidence_for` unanimity — in-window stamp plus
            # a non-empty payload, LIVENESS IRRELEVANT) with full default-CF
            # coverage is provisionally adopted with a backup + sweep-guard.
            # Every decision input (census size, stamp quorum, bare-payload
            # counter-evidence, all-past, coverage) comes from ONE census pass so
            # the inputs are mutually consistent.
            survey = self._survey_backfill_pending()
            if survey.all_stamped:
                if self._ttl_rollback:
                    # The operational rollback lever suppresses the
                    # cold provisional adopt on a fresh volume — stay legacy,
                    # quarantine the census (byte-identical), WARN.
                    logger.warning(
                        "Recovery at path=%s: cold v3.24.0 auto-adopt SUPPRESSED by "
                        "QUIXSTREAMS_STATE_TTL_ROLLBACK=1; the store stays in legacy "
                        "mode, every value reads back byte-identical, and the %d "
                        "censused key(s) are quarantined (unset the env var and "
                        "restart to re-enable auto-adopt).",
                        self._path,
                        survey.pending_count,
                    )
                    return
                if survey.all_past:
                    # WARN AND CONTINUE -- never a refusal. Every censused stamp
                    # being in the past is not counter-evidence:
                    #  - the "legacy dedup shape" it used to stand in for is
                    #    excluded by EVIDENCE instead: a bare 8-byte value fails
                    #    the quorum above (``survey.bare_payloads``), so an
                    #    all-past census that reaches here carries real payloads
                    #    under its stamps;
                    #  - refusing is actively destructive. A store filled by
                    #    v3.24.0 with a 120 s TTL and cold-restored minutes later
                    #    has EVERY stamp in the past by the time recovery
                    #    completes: refusing leaves its expired keys unindexed
                    #    behind a quarantined census, and the first live ttl=
                    #    write then hands the same values to the wrapping
                    #    backfill, which DOUBLE-STAMPS them into the very
                    #    deserializer crash this path exists to prevent.
                    # Adopting is the correct outcome: values stay byte-identical,
                    # the index is rebuilt from their own stamps, and the bounded
                    # sweep reclaims them once event-time passes those stamps.
                    logger.warning(
                        "Auto-adopt at path=%s: all %d censused stamp(s) are "
                        "already in the past — historically the 'legacy dedup "
                        "shape' signal, which no longer refuses adoption because "
                        "every censused value carries a non-empty payload under an "
                        "in-window stamp (a bare 8-byte dedup value would have "
                        "failed the quorum). This is the ordinary shape of a "
                        "short-TTL store restarted after more than one TTL window: "
                        "adopting keeps every value byte-identical, rebuilds the "
                        "expiry index from the records' OWN stamps, and lets the "
                        "bounded sweep reclaim them. Set "
                        "QUIXSTREAMS_STATE_TTL_ROLLBACK=1 and restart to keep the "
                        "store legacy instead.",
                        self._path,
                        survey.pending_count,
                    )
                if not survey.covers_default_cf:
                    # Completeness invariant: adoption flips read semantics
                    # STORE-WIDE (once ``uses_ttl_stamps`` is set, every
                    # default-CF read strips a leading 8-byte stamp), so the
                    # census the decision is based on must cover every key the
                    # flip will affect. A warm restart behind its changelog
                    # replays only the TAIL, censusing a strict SUBSET of the
                    # default CF — flipping off that subset would make every
                    # NON-censused key read 8 bytes short with no
                    # ``__ttl_adopt_backup__`` entry to restore from. Stay
                    # legacy, byte-identical; preserve the census (quarantine,
                    # parity with the refusal exits above). A preserved census
                    # can never cause a later false adopt: any future decision
                    # re-proves both the quorum and this coverage against the
                    # then-current default CF.
                    logger.warning(
                        "Refused cold v3.24.0 auto-adopt at path=%s: the pending "
                        "census (%d key(s)) does not cover the whole default CF "
                        "— a partial changelog replay (e.g. a warm restart "
                        "behind the changelog) censuses only the replayed tail "
                        "and cannot prove the non-censused keys are "
                        "v3.24.0-stamped. The store stays legacy, every value "
                        "reads back byte-identical, and the census is preserved "
                        "(quarantined). A full cold rebuild (fresh state volume "
                        "/ clear_state) replays and censuses the complete "
                        "changelog and will auto-adopt safely.",
                        self._path,
                        survey.pending_count,
                    )
                    return
                # 100%-stamped, full-coverage census: provisional (reversible)
                # auto-adopt, whether or not its stamps are still live.
                self._adopt_v3240_stamps()
                return
            if survey.bare_payloads:
                # QUARANTINE — the legacy ``set_bytes()`` dedup shape, and the
                # ONLY refusal that survives the retirement of the all-past
                # heuristic: every censused value decodes as an in-window stamp
                # but at least one holds NOTHING after the 8-byte prefix, which
                # is what a dedup store's "last seen" epoch-ms values look like.
                # Adopting would strip 8 bytes off every read (leaving an empty
                # value) and index records whose "stamps" are really data, so
                # the next sweep would delete the whole store. Stay legacy,
                # byte-identical, and PRESERVE the census as the repair vector
                # (parity with the coverage refusal above) rather than
                # discarding it as an orphan.
                logger.warning(
                    "Refused cold v3.24.0 auto-adopt at path=%s: %d of the %d "
                    "censused value(s) are bare 8-byte values with no payload "
                    "after the prefix (legacy dedup shape / set_bytes 'last "
                    "seen' epoch-ms), so the store is NOT uniformly "
                    "TTL-stamped. It stays legacy, every value reads back "
                    "byte-identical, and the census is preserved "
                    "(quarantined). If this really is a v3.24.0 store, set "
                    "%s=1 and restart to force the flip.",
                    self._path,
                    survey.bare_payloads,
                    survey.pending_count,
                    TTL_FORCE_FLIP_ENV_VAR,
                )
                return
            # Sub-100% "looks-like": a v3.24.0 store would be 100% stamped, so a
            # sub-100% census is genuine legacy and must not leave a persistent
            # census burdening a pure-legacy store. Discard after the heuristic WARN.
            self._warn_if_looks_like_v3240_upgrade()
            self._discard_backfill_pending()
            return

        # BRANCH A — this-branch evidence present (saw_stamped or persisted-flipped
        # at open): the census is interrupted-migration leftovers → completion.
        if not self.uses_ttl_stamps:
            # Defensive: a stamped record was seen but the partition is somehow
            # not flipped (the same header flips it, so this is unreachable in
            # practice). Do not run completion on an unflipped partition.
            return

        pending_count = self._count_backfill_pending()
        if pending_count == 0:
            if self._backfill_in_progress():
                # DEFENSIVE: the census is empty AND the ledger is empty (the
                # resume branch above already tested it and fell through), yet a
                # live backfill is durably marked in flight. An empty census
                # cannot be read as "fully migrated" here, so do NOT latch the
                # done-marker — latching it would permanently strand any
                # un-stamped legacy leftover on a flipped store with "never redo".
                #
                # Nothing is repaired either: the ledger is the only sound driver
                # for a resume (its complement is exactly the not-yet-stamped
                # keys), and an empty one would drive the resume over the WHOLE
                # default CF and double-wrap anything already stamped. Refusing to
                # lie is non-destructive and leaves the store re-completable; a
                # value-sniffing full-CF scan is not an option on this path.
                #
                # This should be unreachable: the ledger is written in the same
                # WriteBatch as every value the backfill stamps, and while this
                # marker is set changelog replay ledgers every header-true
                # default-CF record it applies — so a flipped store with this
                # marker cannot have an empty ledger unless something stamped a
                # value outside both paths.
                logger.warning(
                    "Recovery at path=%s: the __ttl_backfill_pending__ census is "
                    "empty but __ttl_backfill_in_progress__ is set with an EMPTY "
                    "__ttl_backfill_stamped__ ledger — an interrupted live "
                    "backfill with no usable resume cursor. NOT producing the "
                    "migration-done marker (it would latch 'done, never redo' "
                    "over any un-stamped leftover); leaving the store "
                    "re-completable. Re-seed the state from source if reads look "
                    "truncated.",
                    self._path,
                )
                return
            # Fully-migrated MIXED changelog: the census drained to empty during
            # replay and no live backfill is durably in flight (the guard above),
            # so the empty census really does mean "nothing left to stamp". The
            # migration IS complete but no done-marker was ever
            # produced, so every future cold restore would re-walk the census.
            # Produce the marker now to record "done, never redo".
            # Best-effort: this session stamped nothing, so a failed marker flush
            # must NOT fail recovery — it only forgoes the optimization (the next
            # restart re-derives the same empty census and retries the marker).
            try:
                self._produce_migration_done_marker()
            except (ChangelogFlushError, KafkaProducerDeliveryError):
                # The marker routes through
                # ``InternalProducer.produce()`` / ``flush()``, which raise
                # ``KafkaProducerDeliveryError`` (NOT ``ChangelogFlushError``) on a
                # latched delivery error from a sibling partition on the shared
                # migration producer. Both must be swallowed here: this best-effort
                # branch stamped nothing this session, so a failed marker must NOT
                # fail recovery — it only forgoes the optimization (the next restart
                # re-derives the same empty census and retries). Widened to the
                # empty-census branch ONLY; the critical backfill/completion paths
                # keep propagating.
                logger.warning(
                    "Recovery at path=%s: state fully migrated (empty pending "
                    "census) but the done-marker changelog flush/delivery failed; "
                    "leaving the store unmarked. Recovery continues; the marker "
                    "will be retried on the next restart.",
                    self._path,
                )
            return

        if self._pending_census_unanimously_stamped():
            # All-stamped census on an ALREADY-FLIPPED store: the header-absent
            # leftovers are either genuine legacy that completion should wrap
            # once OR already-stamped v3.24.0 that completion would DOUBLE-WRAP.
            # Liveness is NOT part of this gate: an all-past census of
            # stamp-shaped values with real payloads is the ordinary shape of a
            # short-TTL store restarted late, and routing it into the wrap-once
            # completion is precisely how an already-stamped value becomes
            # ``8B||8B||json``. The legacy dedup shape liveness stood in for
            # (bare 8-byte values) fails this gate on the payload rule instead
            # and still completes as a legacy wrap-once below.
            if self._legacy_records_ttl is None or not self._recovery_saw_stamped:
                # Keep the values VERBATIM via the reversible provisional adopt
                # (backup + sweep-guard + corroboration).
                #
                # ``legacy_records_ttl`` remains the explicit "wrap once"
                # override, but ONLY when a header-true cohort actually replayed
                # this session (``_recovery_saw_stamped``). Without one there is
                # no cohort to be uniform with, and the store reached BRANCH A on
                # the persisted flag alone -- including a flip forced at open by
                # ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP``, whose whole premise is
                # "the values here are already TTL stamps". Wrapping them because
                # a ``legacy_records_ttl`` happens to be configured would
                # double-stamp exactly the store the operator was rescuing.
                if self._ttl_rollback:
                    # The rollback lever suppresses the (cold-heuristic)
                    # auto-adopt; keep the leftovers verbatim, quarantine the census.
                    logger.warning(
                        "Recovery at path=%s: ambiguous flipped all-stamped census "
                        "auto-adopt SUPPRESSED by QUIXSTREAMS_STATE_TTL_ROLLBACK=1; "
                        "the %d leftover value(s) are kept verbatim and the census "
                        "is quarantined. Set legacy_records_ttl to complete as a "
                        "legacy migration, or unset the env var to keep the v3.24.0 "
                        "stamps.",
                        self._path,
                        self._count_backfill_pending(),
                    )
                    return
                # No census-completeness gate here (unlike Branch B): the
                # partition is ALREADY flipped on independent evidence (the
                # persisted flag or a header-true replay), so this adopt cannot
                # change read semantics for any non-censused key — it only
                # backs up / indexes the censused leftovers verbatim.
                self._adopt_v3240_stamps()
                return
            # else: legacy_records_ttl is set AND a header-true cohort replayed
            # this session -> the operator asserted legacy-migration intent for a
            # genuine mixed changelog; fall through to the completion derivation
            # below (wrap once at the cohort's expiry).

        legacy_records_ttl = self._legacy_records_ttl
        if legacy_records_ttl is not None:
            # The leftovers get the LATER of two fully-formed EXPIRIES:
            #   - the configured one, ``_recovery_now_ms + legacy_records_ttl``.
            #     ``_recovery_now_ms`` was captured on the first stamped
            #     default-CF replay (exactly when ``_recovery_saw_stamped`` was
            #     set), so it is normally populated here; it is captured
            #     defensively below if a stamped record was seen but no
            #     non-sentinel stamp ever set it. It derives expiries ONLY and is
            #     NOT seeded into the live ``_high_water_ms`` clock (that seed is
            #     removed so an event-time-lagging workload never over-expires its
            #     own post-recovery writes);
            #   - the surviving cohort's own latest expiry: the max stamp the
            #     replayed survivors carried (``_recovery_max_survivor_expiry_ms``),
            #     or the max on-disk ``__ttl_index__`` stamp when there was no
            #     replay this session (the offset-caught-up restart).
            # Both terms are EXPIRIES, so they are COMPARED, not summed: a
            # survivor stamp is already ``survivor_event_time + survivor_ttl``, and
            # adding another ttl on top of it would grant the leftovers a whole
            # extra ttl of life their cohort never had.
            # COHORT UNIFORMITY is the invariant. The survivors and the leftovers
            # are one cohort in one store, so the leftovers must expire no EARLIER
            # than the cohort's latest known expiry — and no later. Both sweep
            # paths and the read filter judge them on ``_high_water_ms`` (EVENT
            # time, which replay never advances), so a wallclock-only expiry on an
            # event-ahead store sits BELOW the survivors' stamps: advancing the
            # event clock to any point between the two sweeps the leftovers while
            # their cohort-mates live on — completion destroying exactly the
            # records it exists to preserve. Taking the max removes that asymmetry
            # without extending the cohort's life. Evidence that is absent, or
            # past-dated after long downtime, simply loses the max, leaving
            # exactly ``wallclock + legacy_records_ttl``.
            if self._recovery_now_ms is None:
                self._recovery_now_ms = self._now_ms()
            recovery_now_ms = self._recovery_now_ms
            survivor_evidence_ms = (
                self._recovery_max_survivor_expiry_ms
                if self._recovery_max_survivor_expiry_ms is not None
                else self._max_index_stamp_ms()
            )
            config_expiry_ms = recovery_now_ms + _ttl_to_ms(legacy_records_ttl)
            raw_expiry_ms = config_expiry_ms
            basis = "wallclock-at-rebuild + legacy_records_ttl"
            if (
                survivor_evidence_ms is not None
                and survivor_evidence_ms > raw_expiry_ms
            ):
                raw_expiry_ms = survivor_evidence_ms
                basis = "max-surviving-cohort-stamp"
            # Clamp the winner: only the ADDITIVE config side can overflow (a
            # survivor stamp is an already-written value, held below
            # ``_MAX_PLAUSIBLE_STAMP_MS`` by the write-side reject). Mirrors the
            # backfill / per-write bound so a large legacy_records_ttl cannot
            # strand the leftover records as unreadable over-range stamps.
            # Over-range clamps to never-expire (readable, never mass-deleted).
            expires_at_ms = clamp_additive_expiry(raw_expiry_ms)
            if expires_at_ms != raw_expiry_ms:
                logger.warning(
                    "Recovery-completion expiry %d (basis: %s) exceeds the "
                    "maximum readable stamp (%d) at path=%s; clamping to "
                    "never-expire (SENTINEL) so the leftover legacy record(s) "
                    "stay readable.",
                    raw_expiry_ms,
                    basis,
                    _MAX_PLAUSIBLE_STAMP_MS,
                    self._path,
                )
            logger.info(
                "Recovery: completing interrupted legacy-TTL migration at "
                "path=%s; %d leftover legacy record(s) will be stamped with "
                "expiry=%d (basis: %s; the later of "
                "wallclock+legacy_records_ttl=%d and the max surviving cohort "
                "stamp %s, so the leftovers expire WITH their cohort and never "
                "before it).",
                self._path,
                pending_count,
                expires_at_ms,
                basis,
                config_expiry_ms,
                survivor_evidence_ms,
            )
        else:
            # Config absent: derive a uniform expiry from the surviving stamped
            # cohort, CLAMPED against the recovery clock —
            # the survivor-derived value can be in the PAST. On an
            # offset-caught-up warm restart after downtime longer than the TTL
            # window there is NO replay, so ``_recovery_max_survivor_expiry_ms`` is
            # unset and the fallback is the max ON-DISK ``__ttl_index__`` stamp,
            # which the downtime may have carried into the past. Stamping the
            # leftovers with a past expiry would mass-delete them on the next sweep
            # (forbidden — Quix Cloud has no state reset), while the SAME changelog
            # cold-restored yields SENTINEL_NEVER (kept forever) — nondeterministic
            # opposite outcomes. The reference clock is the recovery wallclock, the
            # same clock the replay latest-record-wins drop filter used, so warm
            # and cold restores of one changelog converge; over-clamping to
            # SENTINEL_NEVER only ever over-keeps (safe), never deletes.
            now = (
                self._recovery_now_ms
                if self._recovery_now_ms is not None
                else self._now_ms()
            )
            survivor_expiry = (
                self._recovery_max_survivor_expiry_ms
                if self._recovery_max_survivor_expiry_ms is not None
                else self._max_index_stamp_ms()
            )
            if survivor_expiry is not None and survivor_expiry > now:
                # A genuine FUTURE survivor stamp: align the leftovers with the
                # max surviving future stamp of their backfill cohort.
                expires_at_ms = survivor_expiry
                logger.warning(
                    "Recovery: completing interrupted legacy-TTL migration at "
                    "path=%s WITHOUT legacy_records_ttl configured; %d leftover "
                    "legacy record(s) will be stamped with expiry=%d, derived "
                    "from the max surviving future stamp of their backfill cohort "
                    "(the original flip ttl is not recoverable on a cold "
                    "restore). This completion produces the migration-done marker "
                    "at the end, which blocks re-entry, so the derived window "
                    "cannot be changed after the fact.",
                    self._path,
                    pending_count,
                    expires_at_ms,
                )
            else:
                # No surviving stamp, OR the only derivable expiry (a past
                # ``_max_index_stamp_ms()`` on a warm restart after downtime, or
                # an all-expired cohort) is already <= the recovery clock. Keep
                # the leftovers never-expiring rather than stamping a past expiry
                # the next sweep would delete.
                expires_at_ms = SENTINEL_NEVER
                logger.warning(
                    "Recovery: completing interrupted legacy-TTL migration at "
                    "path=%s WITHOUT legacy_records_ttl configured; the only "
                    "available expiry to derive from is already in the past "
                    "relative to the recovery clock (%d), so stamping the %d "
                    "leftover legacy record(s) with it would delete them on the "
                    "next sweep. Retaining them as never-expiring (SENTINEL_NEVER) "
                    "to honor the never-mass-delete guarantee. NOTE: these records "
                    "cannot be retroactively re-stamped — the migration-done "
                    "marker produced at the end of this completion blocks "
                    "re-entry — so they next carry a finite expiry only when the "
                    "application overwrites those keys with an explicit ttl=.",
                    self._path,
                    now,
                    pending_count,
                )
        completed = self._complete_pending_backfill(
            expires_at_ms=expires_at_ms,
            chunk_size=self._legacy_backfill_chunk_size,
            total_pending=pending_count,
        )
        # Flag-last: the migration is now complete, so produce +
        # persist the durable done-flag marker AFTER the last stamped record. A
        # crash before this leaves the store re-completable from the (now-more-
        # stamped) changelog; a subsequent restore that sees the marker never
        # re-enters completion. The call also persists ``__ttl_enabled__``
        # BEFORE the marker (see :meth:`_produce_migration_done_marker`), so the
        # store this completion just re-stamped can never be reopened unflagged —
        # the crash loop on the first live read after a COMPLETED migration.
        self._produce_migration_done_marker()
        logger.info(
            "Recovery: completed legacy-TTL migration at path=%s; stamped %d "
            "leftover record(s); __ttl_backfill_pending__ is now empty.",
            self._path,
            completed,
        )

    def _produce_migration_done_marker(self) -> None:
        """
        Persist the flip, then produce + persist the durable "migration done"
        marker.

        **Flip BEFORE marker** — the on-disk invariant every caller depends on is
        "done-marker present ⟹ ``__ttl_enabled__`` present". The marker means
        "this store is TTL-enabled and fully migrated", so a store carrying the
        marker without the flip flag opens in LEGACY mode over values that are
        all stamped and hands ``8B||payload`` to the value deserializer on the
        first ``state.get()`` — a crash loop on every restart. Persisting the flag
        FIRST, in its own durable write, makes that shape unproducible at every
        crash point: crash between the two and the store reopens flipped (reads
        correct) and still UNMARKED, so recovery re-enters the completion, which
        is idempotent (a key leaves ``__ttl_backfill_pending__`` only once it has
        been stamped). The reverse order — marker first — is the shape that
        crash-loops, which is why the flag is not written after the marker or in
        the same batch as it.

        Every caller (recovery completion, the empty-census marker, the
        live-backfill resume, adoption corroboration) reaches here on an
        already-flipped partition, so in the normal case this write is a
        no-op-equivalent rewrite of a flag some earlier path already persisted;
        it exists so no future caller has to remember.

        **Changelog-first ordering** — mirroring :meth:`_flush_backfill_changelog`
        and the invariant it enforces everywhere else: the marker is produced to
        the changelog and its delivery confirmed with a bounded flush BEFORE it is
        written to the local ``__ttl_system__`` CF. So the local store never
        records "migration done" ahead of the changelog:

        - a failed / timed-out flush raises :class:`ChangelogFlushError`, leaving
          the store **unmarked** so the next completion retries the marker;
        - a crash AFTER the flush but before the local write is safe — the marker
          replays from the changelog on the next recovery and re-latches
          ``_recovery_saw_migration_done`` (idempotent, same reserved key).

        The metadata flip flag is local-only (lost on a fresh volume), so the
        changelog-carried marker is what a cold rebuild learns "TTL enabled +
        backfill done, never redo" from. Used by the recovery-completion path; the
        live-enable paths instead stage the marker into the transaction cache
        (``RocksDBPartitionTransaction._write_migration_done_marker_to_cache``)
        so it rides the flip flush, where
        ``_write_flip_metadata_to_cache`` stages the flag into the very same
        batch — so the invariant holds atomically there, and :meth:`write`
        re-asserts the flag if that batch ever aborts.
        """
        if type(self).uses_ttl_stamps:
            # Gated on the CLASS flag so a windowed / timestamped opt-out can
            # never be flagged as TTL (those subclasses never call this method,
            # but the gate keeps that a property of the code rather than of the
            # call graph).
            self.uses_ttl_stamps = True
            self.get_or_create_column_family(TTL_INDEX_CF_NAME)
            self._stamp_flip_metadata()
        marker_value = int_to_bytes(STATE_FORMAT_VERSION)
        if self._changelog_producer is not None:
            # PER-PHASE delivery accounting: this marker phase gets its own
            # counter object, so its confirm judges only its own produce/ack
            # pair. An ack from any earlier phase on this partition (the
            # empty-census best-effort marker whose delivery failure
            # ``complete_recovery`` swallowed, an earlier chunked backfill) is
            # credited to THAT phase's object and cannot be observed here —
            # neither to wedge this marker nor to falsely confirm it.
            phase = MigrationDeliveryPhase()
            self._changelog_producer.produce(
                key=TTL_MIGRATION_DONE_KEY,
                value=marker_value,
                headers={
                    CHANGELOG_CF_MESSAGE_HEADER: TTL_SYSTEM_CF_NAME,
                    CHANGELOG_PROCESSED_OFFSETS_MESSAGE_HEADER: json_dumps(None),
                },
                # This recovery-completion done-marker is produced with no
                # open checkpoint transaction, so it MUST use the non-transactional
                # migration route under exactly-once (a transactional produce
                # outside a transaction is invalid).
                migration=True,
                # Count this record against THIS phase's outstanding.
                on_delivery=phase.on_delivery,
            )
            phase.record_produced()
            # Confirm the marker is durably on the changelog BEFORE the local
            # write; a stuck broker raises rather than marking the store done
            # ahead of the changelog (which would defeat the once-only guarantee
            # on a later cold rebuild that never sees the marker).
            self._flush_backfill_changelog(self._changelog_producer, phase)
        batch = WriteBatch(raw_mode=True)
        batch.put(
            TTL_MIGRATION_DONE_KEY,
            marker_value,
            self.get_column_family_handle(TTL_SYSTEM_CF_NAME),
        )
        self._write(batch)

    def _resume_interrupted_live_backfill(self) -> None:
        """
        Resume an interrupted in-place live legacy backfill after a warm restart.
        Entered from :meth:`complete_recovery` when the store is flipped, the
        ``__ttl_backfill_stamped__`` ledger is non-empty, and no done-marker
        exists — an in-place :meth:`backfill_legacy_records` that produced some
        chunks to the changelog but crashed before the flag-last flip, then flipped
        via changelog replay on this warm restart. The
        un-stamped legacy leftovers sit below the replayed offset range and were
        never censused, so they must be finished here.

        The ledger it drives off is populated by committed chunks AND — for a
        chunk lost in its produce→commit window, including the very FIRST chunk,
        where nothing committed and the ledger opened EMPTY — by
        :meth:`recover_from_changelog_message`, which ledgers replayed header-true
        records while ``__ttl_backfill_in_progress__`` is armed. Both routes leave
        the same invariant: ledger == the keys already stamped on disk.

        Re-invokes the existing :meth:`backfill_legacy_records` over the ledger
        complement (its census excludes ledger members, so it re-stamps exactly the
        not-yet-stamped remainder — chunked, changelog-first, flush-confirmed,
        ledger + progress updated atomically per chunk). This is inherently
        resumable: interrupting the resume and restarting again re-derives the
        (now-smaller) complement and converges, never double-wrapping an
        already-stamped value.

        Expiry: the resumed leftovers inherit the SAME uniform window their
        already-migrated cohort received, derived from the surviving stamped cohort
        (deterministic, a fixed on-disk value):

        - ``_recovery_max_survivor_expiry_ms`` (max replayed future stamp) if replay
          happened this session; else
        - ``_max_index_stamp_ms()`` (max on-disk ``__ttl_index__`` stamp — the
          persisted survivor cohort) on an offset-caught-up second restart with no
          replay, but ONLY while it is still in the future relative to the recovery
          clock; else
        - ``SENTINEL_NEVER`` + a WARN when there is no surviving future stamp —
          the index is empty OR its max stamp is already in the PAST after
          downtime (clamped against the recovery clock) — never a
          past/derived expiry that would mass-delete the leftovers on the next
          sweep.

        ``legacy_records_ttl`` config is deliberately NOT preferred here (unlike the
        cold-restore completion path): the survivors on this same volume were
        stamped at event-time ``high_water + ttl``, so matching them keeps the whole
        backfilled cohort on one uniform window.
        """
        # Step 1 — defensive flip guard (normally already flipped by replay).
        if not self.uses_ttl_stamps:
            self.uses_ttl_stamps = True
            self.get_or_create_column_family(TTL_INDEX_CF_NAME)
            self._stamp_flip_metadata()

        # Step 2 — derive the uniform expiry (survivor-derived), CLAMPED against
        # the recovery clock.
        now = (
            self._recovery_now_ms
            if self._recovery_now_ms is not None
            else self._now_ms()
        )
        if self._recovery_max_survivor_expiry_ms is not None:
            # A replayed survivor: the latest-record-wins drop filter already
            # dropped past-dated stamps this session, so this is future by
            # construction — no clamp needed.
            expires_at_ms = self._recovery_max_survivor_expiry_ms
        elif (
            max_index_stamp := self._max_index_stamp_ms()
        ) is not None and max_index_stamp > now:
            # Offset-caught-up second restart (no replay): the max ON-DISK index
            # stamp is the persisted survivor cohort — but only usable while it is
            # still in the future relative to the recovery clock.
            expires_at_ms = max_index_stamp
        else:
            # No replayed survivor AND the max on-disk index stamp is absent OR
            # already in the past relative to the recovery clock (a warm restart
            # after downtime past the window). Stamp the complement never-expiring
            # rather than deleting it on the next sweep.
            expires_at_ms = SENTINEL_NEVER
            logger.warning(
                "TTL legacy backfill RESUME at path=%s: no surviving future stamp "
                "to derive the cohort expiry from (the max on-disk index stamp is "
                "absent or already in the past relative to the recovery clock %d); "
                "stamping the un-stamped complement as never-expiring "
                "(SENTINEL_NEVER) rather than deleting it on the next sweep. NOTE: "
                "the resume path deliberately does not consult legacy_records_ttl; "
                "these records next carry a finite expiry only when overwritten "
                "with an explicit ttl=.",
                self._path,
                now,
            )

        # Step 3 — RESUME STARTED, then re-run the existing backfill over the
        # ledger complement (census excludes ledger members).
        logger.info(
            "TTL legacy backfill RESUME STARTED: interrupted live migration "
            "detected at path=%s (flipped, ledger non-empty, no done-marker); "
            "resuming over the un-stamped complement with expiry=%d.",
            self._path,
            expires_at_ms,
        )
        resumed = self.backfill_legacy_records(
            expires_at_ms=expires_at_ms,
            changelog_producer=self._changelog_producer,
            processed_offsets=None,
            staged_default_keys=set(),
            chunk_size=self._legacy_backfill_chunk_size,
            # The don't-double-stamp guard is OFF here, and only here: the
            # non-empty ledger proves THIS volume's own backfill stamped the
            # cohort, so its complement is not-yet-stamped by construction. A
            # complement value whose bytes merely LOOK stamped (the documented
            # ``_safe_decode_stamp`` byte-coincidence -- e.g. the lone
            # header-absent record a warm restart re-replays on the inclusive
            # offset boundary) must still be wrapped once, or it would be the
            # single unstamped record left behind on a "completed" migration.
            skip_already_stamped=False,
        )

        # Step 4 — done-marker flag-last (changelog-first, non-transactional).
        self._produce_migration_done_marker()

        # Step 5 — cleanup (now marker-gated): the marker is present, so this
        # drops the ledger + progress counter.
        self._cleanup_completed_backfill_bookkeeping()
        # Also drop any orphan recovery pending census. Warm-restart recovery
        # re-replays the stored changelog offset INCLUSIVELY (recovery.py, back-
        # compat), so a header-absent legacy record on the replay boundary can be
        # re-censused into ``__ttl_backfill_pending__`` even though the resume
        # drives its census from the ledger, not from pending. That entry is a
        # harmless orphan once the migration is done, but leaving it trips census-
        # based hygiene checks. Draining it here (AFTER the resume has stamped the
        # ledger complement and produced the done-marker — never before/during the
        # resume decision) keeps the completed store's pending CF empty.
        self._discard_backfill_pending()

        # Step 6 — RESUME COMPLETED.
        logger.info(
            "TTL legacy backfill RESUME COMPLETED: stamped %d leftover record(s) "
            "at path=%s; done-marker produced, backfill bookkeeping cleaned.",
            resumed,
            self._path,
        )

    def _warn_if_looks_like_v3240_upgrade(self, sample_size: int = 256) -> None:
        """
        Emit ONE prominent WARNING when a censused-but-never-flipped population
        LOOKS like a stock-v3.24.0 cold restore.

        v3.24.0 wrote 8-byte-stamped values but produced changelog records
        WITHOUT the ``__ttl_stamped__`` header and WITHOUT ``__ttl_index__``
        records, so a cold restore has no structural signal to tell it apart from
        a genuine v3.23.6 legacy store. Sample up to ``sample_size`` censused
        keys, point-get their default-CF values, and count how many pass the
        strict stamp validator :func:`_safe_decode_stamp`. If at least half look
        like stamps, warn.

        This method now fires only for the sub-100% "looks-like-but-not-all"
        case: the :meth:`complete_recovery` gate returns before reaching this
        WARN both for a 100%-stamped census (provisional auto-adopt, whether or
        not its stamps are still live) and for a census holding bare 8-byte
        values (quarantine). A sub-100% census is genuine legacy (a v3.24.0
        store is 100% stamped), so it is never adopted.

        HARD CONSTRAINT: the sampled bytes are used ONLY to decide whether to log —
        never to strip, flip, or re-route data. The values still land verbatim as
        legacy, and the census is discarded after this WARN. False positives (a
        genuine legacy store whose values start with plausible-stamp bytes) are
        benign; the message says it is heuristic.
        """
        pending_cf = self.get_or_create_column_family(TTL_BACKFILL_PENDING_CF_NAME)
        default_cf = self.get_or_create_column_family("default")
        sampled = 0
        plausible = 0
        for raw_key in pending_cf.keys():
            value = default_cf.get(cast(bytes, raw_key), default=None)
            if value is not None:
                sampled += 1
                if _safe_decode_stamp(cast(bytes, value)) is not None:
                    plausible += 1
            if sampled >= sample_size:
                break
        if sampled and plausible / sampled >= 0.5:
            logger.warning(
                "Recovery at path=%s replayed a header-absent (legacy) changelog "
                "whose values mostly decode as 8-byte TTL stamps (%d/%d sampled). "
                "This LOOKS like a cold restore of a stock v3.24.0 store, which "
                "wrote stamped values WITHOUT the __ttl_stamped__ header; such "
                "records land verbatim as legacy and may read back with a "
                "spurious 8-byte prefix. This is a HEURISTIC detection only: NO "
                "automatic repair is applied and no value is modified (there is "
                "no reliable structural signal to classify these records). If "
                "this is a genuine v3.24.0 upgrade, re-seed the state from source "
                "or follow the release-note guidance / contact support; if it is "
                "a genuine pre-TTL v3.23.6 store, this warning is a benign false "
                "positive.",
                self._path,
                plausible,
                sampled,
            )

    def _all_pending_values_are_stamped(self) -> bool:
        """
        Total-quorum strict stamp validation over the pending census (the
        self-heal path). Point-get each pending key's default-CF value and
        require EVERY one to pass ``_safe_decode_stamp``; **short-circuit on the
        first failure**, so a pure-legacy store (population 1) typically pays a
        single point-get and the 99% legacy path is not taxed.

        This byte inspection makes ONLY the store-level, all-or-nothing adoption
        decision — never a per-record routing choice (per-record byte-heuristics
        are banned). Returns ``False`` on an empty census (no
        adoption without positive evidence).
        """
        pending_cf = self.get_or_create_column_family(TTL_BACKFILL_PENDING_CF_NAME)
        default_cf = self.get_or_create_column_family("default")
        saw_any = False
        for raw_key in pending_cf.keys():
            saw_any = True
            value = default_cf.get(cast(bytes, raw_key), default=None)
            if value is None or _safe_decode_stamp(cast(bytes, value)) is None:
                return False
        return saw_any

    def _pending_census_unanimously_stamped(self) -> bool:
        """
        The BRANCH-A (already-flipped store) census gate: True iff the pending
        census is non-empty and EVERY censused key's default-CF value is a TTL
        stamp under the shared evidence rule :func:`_stamp_evidence_for` — an
        in-window expiry or the sentinel, plus a NON-EMPTY payload.
        **Short-circuits on the first failure**, so a genuine legacy census
        (population 1) typically pays a single point-get.

        Liveness is deliberately NOT part of it (see the call site): every stamp
        being expired is the ordinary shape of a short-TTL store restarted late,
        and wrapping such a census once more double-stamps it. The dedup shape a
        liveness test would catch — bare 8-byte epoch-ms values — fails this
        gate on the payload requirement instead and is completed as a legacy
        wrap-once.

        Deliberately stricter than :meth:`_all_pending_values_are_stamped`,
        which stays on the RAW validator because its caller (the done-marker
        branch) already holds durable proof that the census is stamped and must
        also accept a legitimately EMPTY user value (``set_bytes(key, b"")``
        under a ttl).

        The reference clock is the recovery clock (``_recovery_now_ms`` when a
        stamped record replayed this session, else the wallclock) and bounds
        only the plausibility window.
        """
        now = (
            self._recovery_now_ms
            if self._recovery_now_ms is not None
            else self._now_ms()
        )
        pending_cf = self.get_or_create_column_family(TTL_BACKFILL_PENDING_CF_NAME)
        default_cf = self.get_or_create_column_family("default")
        saw_any = False
        for raw_key in pending_cf.keys():
            saw_any = True
            value = default_cf.get(cast(bytes, raw_key), default=None)
            if value is None:
                return False
            if _stamp_evidence_for(cast(bytes, value), now) != "stamped":
                return False
        return saw_any

    def _survey_backfill_pending(self) -> _PendingCensusSurvey:
        """
        ONE-pass survey of the ``__ttl_backfill_pending__`` census for the cold
        auto-adopt decision (Branch B of :meth:`complete_recovery`): a single
        census walk (one default-CF point-get per key) computes the census
        size, the stamp quorum, the bare-payload counter-evidence and the
        all-past log fact together, then a single default-CF key walk proves
        census completeness.

        Quorum (``all_stamped``): EVERY censused key must have a live
        default-CF value that :func:`_stamp_evidence_for` classifies
        ``"stamped"`` — an in-window expiry (or the sentinel) AND a non-empty
        payload. The survey **short-circuits on the first UNDECODABLE value**,
        so a pure-legacy store (population 1) typically pays a single point-get
        and the 99% legacy path is not taxed. An empty census fails the quorum
        (no adoption without positive evidence). This byte inspection makes
        ONLY the store-level, all-or-nothing adoption decision — never a
        per-record routing choice (per-record byte-heuristics are banned).

        Counter-evidence (``bare_payloads``): censused values that decode
        in-window but hold NOTHING after the 8-byte prefix — the legacy
        ``set_bytes()`` dedup shape. The walk does NOT short-circuit on these:
        the count is what the caller quarantines on, and it names the shape in
        the refusal. It is reported as 0 on the undecodable short-circuit exit,
        where it is not fully computed.

        All-past (``all_past``): True iff the MAX censused stamp is ``<= the
        recovery clock`` (a ``SENTINEL_NEVER`` stamp counts as future).
        **LOGGING ONLY** — it does not refuse adoption. Every stamp being
        expired is the ordinary shape of a short-TTL store restarted after
        more than one TTL window, and refusing such a census strands every
        expired key unindexed behind a quarantine. The dedup shape that
        refusal would protect against is caught by ``bare_payloads``.

        Coverage (``covers_default_cf``): True iff the census covers EVERY
        default-CF key. Invariant: adoption flips read semantics store-wide,
        so the census it is decided on must cover exactly the keys the flip
        will affect. The proof REQUIRES census ⊆ default keys (else count
        equality is not set equality) — that subset fact is established by the
        quorum loop of THIS SAME pass (each censused key point-verified a live
        default-CF value), so the precondition cannot be reordered away at a
        call site: coverage is only computed after the quorum has passed
        inside this method. The default-CF key walk short-circuits as soon as
        its count exceeds the census count.
        """
        pending_cf = self.get_or_create_column_family(TTL_BACKFILL_PENDING_CF_NAME)
        default_cf = self.get_or_create_column_family("default")
        now = (
            self._recovery_now_ms
            if self._recovery_now_ms is not None
            else self._now_ms()
        )
        count = 0
        bare = 0
        max_stamp: Optional[int] = None
        saw_never = False
        for raw_key in pending_cf.keys():
            value = default_cf.get(cast(bytes, raw_key), default=None)
            evidence = (
                "unstamped"
                if value is None
                else _stamp_evidence_for(cast(bytes, value), now)
            )
            if evidence == "unstamped":
                # Quorum failure (or a censused key with no live default-CF
                # value): short-circuit — the remaining fields are unused.
                return _PendingCensusSurvey(
                    pending_count=count,
                    all_stamped=False,
                    all_past=False,
                    covers_default_cf=False,
                    bare_payloads=0,
                )
            count += 1
            if evidence == "bare":
                bare += 1
            stamp = cast(tuple[int, bytes], _safe_decode_stamp(cast(bytes, value)))[0]
            if stamp == SENTINEL_NEVER:
                saw_never = True
            elif max_stamp is None or stamp > max_stamp:
                max_stamp = stamp
        if count == 0:
            # Empty census: no positive evidence, quorum fails.
            return _PendingCensusSurvey(
                pending_count=0,
                all_stamped=False,
                all_past=False,
                covers_default_cf=False,
                bare_payloads=0,
            )
        all_past = not saw_never and max_stamp is not None and max_stamp <= now
        if bare:
            # Bare 8-byte values present: the quorum fails, and the coverage
            # proof below is pointless for a census that cannot be adopted.
            return _PendingCensusSurvey(
                pending_count=count,
                all_stamped=False,
                all_past=all_past,
                covers_default_cf=False,
                bare_payloads=bare,
            )
        # Coverage proof — runs only under the quorum proven above (census ⊆
        # default keys), turning count equality into set equality.
        covers = True
        default_count = 0
        for _ in default_cf.keys():
            default_count += 1
            if default_count > count:
                covers = False
                break
        covers = covers and default_count == count
        return _PendingCensusSurvey(
            pending_count=count,
            all_stamped=True,
            all_past=all_past,
            covers_default_cf=covers,
            bare_payloads=0,
        )

    def _adopt_v3240_stamps(self) -> None:
        """
        PROVISIONAL, REVERSIBLE adoption of the pending census as
        v3.24.0-stamped records (the cold-heuristic path). The 100% stamp quorum
        has already been proven by the caller — :meth:`_survey_backfill_pending`
        (Branch B) or :meth:`_pending_census_unanimously_stamped` (Branch A) —
        under the shared evidence rule :func:`_stamp_evidence_for`. Liveness is
        NOT a precondition: an all-expired census is adopted too, and its
        records are reclaimed by the sweep once corroboration lifts the
        provisional guard.

        Flip the partition into TTL mode, then for each pending key **keep the
        default-CF value verbatim** — it is already ``8B‖value`` on disk, so there
        is NO re-wrap (each record's own v3.24.0 stamp is preserved). Per key, in
        one ``WriteBatch``:

        - ``__ttl_adopt_backup__.put(key, verbatim original)`` — the reversible
          restore source for the ``QUIXSTREAMS_STATE_TTL_ROLLBACK`` lever;
        - ``__ttl_index__.put(index_key)`` for non-sentinel stamps so the sweep can
          later reclaim the record;
        - ``__ttl_backfill_pending__.delete(key)`` — the durable per-chunk cursor.

        The ``__ttl_adopt_pending__`` marker (== provisional marker) is written and
        ``_adopt_provisional`` set True **BEFORE the first chunk** so the sweep
        suppression is armed throughout adoption: a crash mid-adoption re-loads
        ``_adopt_provisional = True`` from the marker on the next open, so no
        partially-indexed adopted original is ever swept before
        :meth:`complete_recovery` resumes over the remaining census. Backup, index
        and marker are all LOCAL_ONLY (never on the changelog). Idempotent: an
        uncorroborated fresh-volume restart re-derives the census and re-runs
        adoption (the marker rewrite and per-key backup are both idempotent).

        **Chunked.** Committed in bounded chunks of ``legacy_backfill_chunk_size``
        (no new constant), mirroring the proven :meth:`_complete_pending_backfill`
        skeleton minus the changelog produce/flush (adoption is changelog-silent).
        """
        if not self.uses_ttl_stamps:
            self.uses_ttl_stamps = True
            self.get_or_create_column_family(TTL_INDEX_CF_NAME)
            self._stamp_flip_metadata()

        # Arm the sweep guard FIRST: persist the provisional marker
        # and set the runtime flag BEFORE the first chunk. Written after the flip
        # metadata but before any index entry exists, so there is never a window
        # in which an INDEXED adopted record is unguarded — and a crash mid-drain
        # re-arms the guard on restart (the marker reloads _adopt_provisional).
        # Value = adoption wallclock so an operator can see when it happened.
        now_ms = (
            self._recovery_now_ms
            if self._recovery_now_ms is not None
            else self._now_ms()
        )
        marker_batch = WriteBatch(raw_mode=True)
        marker_batch.put(
            TTL_ADOPT_PENDING_KEY,
            int_to_bytes(now_ms),
            self.get_column_family_handle(METADATA_CF_NAME),
        )
        self._write(marker_batch)
        self._adopt_provisional = True

        pending_cf = self.get_or_create_column_family(TTL_BACKFILL_PENDING_CF_NAME)
        default_cf = self.get_or_create_column_family("default")
        # Ensure the backup CF exists before its handle is fetched.
        self.get_or_create_column_family(TTL_ADOPT_BACKUP_CF_NAME)
        index_handle = self.get_column_family_handle(TTL_INDEX_CF_NAME)
        pending_handle = self.get_column_family_handle(TTL_BACKFILL_PENDING_CF_NAME)
        backup_handle = self.get_column_family_handle(TTL_ADOPT_BACKUP_CF_NAME)

        chunk_size = self._legacy_backfill_chunk_size
        adopted = 0
        # Seek-based continuation cursor (mirrors _complete_pending_backfill): the
        # per-chunk pending DELETE is the cursor, so an inclusive ``from_key`` seek
        # on the previous chunk's last (now-deleted) key lands on the next live key
        # and the scan never re-walks the accumulating tombstones.
        seek_from: Optional[bytes] = None
        while True:
            chunk_keys: list[bytes] = []
            chunk_iter = (
                pending_cf.items()
                if seek_from is None
                else pending_cf.items(from_key=seek_from)
            )
            for raw_key, _ in chunk_iter:
                chunk_keys.append(cast(bytes, raw_key))
                if len(chunk_keys) >= chunk_size:
                    break
            if not chunk_keys:
                break
            seek_from = chunk_keys[-1]

            batch = WriteBatch(raw_mode=True)
            for key in chunk_keys:
                value = default_cf.get(key, default=None)
                if value is not None:
                    decoded = _safe_decode_stamp(cast(bytes, value))
                    if decoded is not None:
                        stamp, _ = decoded
                        # Back up the pre-adoption original verbatim so a rollback
                        # can restore it byte-identical.
                        batch.put(key, cast(bytes, value), backup_handle)
                        # Sentinel-stamped adopted records are correct never-expire
                        # entries and (per the codec invariant) get no index entry.
                        # Values are NOT re-written — kept verbatim.
                        if stamp != SENTINEL_NEVER:
                            batch.put(encode_index_key(stamp, key), b"", index_handle)
                        adopted += 1
                    # decoded is None is unreachable after the quorum check; stay
                    # defensive and just advance the cursor (delete below).
                # The pending DELETE is the durable per-chunk cursor.
                batch.delete(key, pending_handle)
            self._write(batch)
            del batch

        # The census is drained; drop the CF wholesale as an O(1) belt-and-braces
        # cleanup (harmless if already empty).
        self._discard_backfill_pending()

        logger.warning(
            "Auto-adopted %d v3.24.0-shaped record(s) from the changelog at "
            "path=%s (REVERSIBLE): values kept verbatim, __ttl_index__ rebuilt, "
            "originals backed up to __ttl_adopt_backup__, sweep-deletion suppressed "
            "until corroborated by a live ttl= write. If this is actually a pre-TTL "
            "legacy store, set QUIXSTREAMS_STATE_TTL_ROLLBACK=1 and restart to roll "
            "back (originals restored byte-identical).",
            adopted,
            self._path,
        )

    def _rebuild_index_from_stamped_census(self) -> None:
        """
        Done-marker index rebuild. On a cold restore of a CORROBORATED
        cold-adopted store the header-absent adopted records replay verbatim but
        their LOCAL_ONLY ``__ttl_index__`` did not survive the fresh volume, so
        rebuild it from the still-censused all-stamped records (their stamps are
        kept verbatim) before the census is discarded. Precondition:
        :meth:`_all_pending_values_are_stamped` is True. Chunked over the pending
        CF; the census itself is discarded by the caller.

        DOUBLE-STAMPED values are repaired in passing, exactly as in
        :meth:`_rebuild_index_from_default_cf` and for the same reason (index and
        read path must agree on ONE stamp, and the sweep matches the index entry
        against the on-disk value's stamp).
        """
        pending_cf = self.get_or_create_column_family(TTL_BACKFILL_PENDING_CF_NAME)
        default_cf = self.get_or_create_column_family("default")
        self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        index_handle = self.get_column_family_handle(TTL_INDEX_CF_NAME)
        default_handle = self.get_column_family_handle("default")
        now_ms = self._now_ms()

        chunk_size = self._legacy_backfill_chunk_size
        rebuilt = 0
        unwrapped_count = 0
        chunk_keys: list[bytes] = []
        batch = WriteBatch(raw_mode=True)
        for raw_key in pending_cf.keys():
            key = cast(bytes, raw_key)
            value = default_cf.get(key, default=None)
            if value is None:
                continue
            decoded = _safe_decode_stamp(cast(bytes, value))
            if decoded is None:
                continue
            stamp, _ = decoded
            unwrapped = _unwrap_double_stamp(cast(bytes, value), now_ms)
            if unwrapped is not None:
                stamp, inner_value = unwrapped
                batch.put(key, inner_value, default_handle)
                unwrapped_count += 1
            if stamp != SENTINEL_NEVER:
                batch.put(encode_index_key(stamp, key), b"", index_handle)
                rebuilt += 1
            chunk_keys.append(key)
            if len(chunk_keys) >= chunk_size:
                self._write(batch)
                batch = WriteBatch(raw_mode=True)
                chunk_keys = []
        if chunk_keys:
            self._write(batch)
        if rebuilt:
            logger.info(
                "Recovery at path=%s: rebuilt %d __ttl_index__ entry(ies) from the "
                "corroborated cold-adopted census before discard (done-marker "
                "path).",
                self._path,
                rebuilt,
            )
        if unwrapped_count:
            logger.warning(
                "Recovery at path=%s: repaired %d DOUBLE-STAMPED censused value(s) "
                "while rebuilding the expiry index (payload was itself a TTL "
                "stamp; an earlier build's legacy backfill re-wrapped "
                "already-stamped v3.24.0 values). The extra stamp was stripped and "
                "each record is indexed at its ORIGINAL expiry.",
                self._path,
                unwrapped_count,
            )

    def _rebuild_index_from_default_cf(self) -> None:
        """
        Warm-adopt index completion. A v3.24.0 preview detected via a
        warm signal (a ``__ttl_format_version__`` / ``__ttl_high_water_ms__``
        marker, or the ``__ttl_index__`` CF) may carry NO index CF, or an EMPTY
        one — a preview build that flipped but never maintained the secondary
        expiry index. That index is ``LOCAL_ONLY`` (never on the changelog), so it
        does not survive a fresh volume either. If the index is absent/empty while
        the default CF holds stamped values, rebuild it verbatim from those stamps
        (non-sentinel only; values are NEVER rewritten) so the sweep can reclaim
        expired records — else the warm-flipped records are unindexed and never
        expire.

        A no-op when the index already holds ≥1 entry (the common warm case: the
        preview maintained it). Chunked over the default CF, ``LOCAL_ONLY``.

        DOUBLE-STAMPED values (``outer||inner_stamp||payload``, left by an
        earlier build's live backfill re-wrapping already-stamped v3.24.0
        values) are REPAIRED here rather than indexed as-is: the
        outer stamp is stripped in the same batch as the index put and the entry
        is written for the record's own INNER expiry. Indexing the outer stamp
        while the read path unwraps to the inner one would make the two disagree,
        and indexing the inner stamp without rewriting the value would make the
        sweep treat the record as a ghost (its ``main_expires_at ==
        idx_expires_at`` check would fail) and leave it unsweepable forever. This
        is the one path that rewrites a default-CF value, and only for a shape
        that no correct build can produce.
        """
        index_cf = self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        # Cheap emptiness probe: a populated index means the preview maintained it
        # — keep it verbatim and skip the default-CF scan entirely.
        if next(iter(index_cf.keys()), None) is not None:
            return
        default_cf = self.get_or_create_column_family("default")
        index_handle = self.get_column_family_handle(TTL_INDEX_CF_NAME)
        default_handle = self.get_column_family_handle("default")
        now_ms = self._now_ms()

        chunk_size = self._legacy_backfill_chunk_size
        rebuilt = 0
        unwrapped_count = 0
        pending_in_chunk = 0
        batch = WriteBatch(raw_mode=True)
        for raw_key, value in default_cf.items():
            decoded = _safe_decode_stamp(cast(bytes, value))
            if decoded is None:
                continue
            key = cast(bytes, raw_key)
            stamp, _ = decoded
            unwrapped = _unwrap_double_stamp(cast(bytes, value), now_ms)
            if unwrapped is not None:
                stamp, inner_value = unwrapped
                batch.put(key, inner_value, default_handle)
                unwrapped_count += 1
                pending_in_chunk += 1
            if stamp != SENTINEL_NEVER:
                # Never-expire stamps get no index entry (codec invariant).
                batch.put(encode_index_key(stamp, key), b"", index_handle)
                rebuilt += 1
                pending_in_chunk += 1
            if pending_in_chunk >= chunk_size:
                self._write(batch)
                batch = WriteBatch(raw_mode=True)
                pending_in_chunk = 0
        if pending_in_chunk:
            self._write(batch)
        if rebuilt:
            logger.info(
                "Warm restart at path=%s: rebuilt %d __ttl_index__ entry(ies) from "
                "the stamped default values (v3.24.0 preview with no local index).",
                self._path,
                rebuilt,
            )
        if unwrapped_count:
            logger.warning(
                "Warm restart at path=%s: repaired %d DOUBLE-STAMPED default-CF "
                "value(s) while rebuilding the expiry index — their payload was "
                "itself a TTL stamp (an earlier build's legacy backfill re-wrapped "
                "already-stamped v3.24.0 values). The extra stamp was stripped and "
                "each record is now indexed at its ORIGINAL expiry, so reads no "
                "longer hand a stamp to the value deserializer.",
                self._path,
                unwrapped_count,
            )

    def corroborate_adoption(self) -> None:
        """
        Adoption corroboration: a live ``state.set(..., ttl=...)`` write
        confirms a PROVISIONAL cold-heuristic adoption is genuine. Called from the
        transaction's :meth:`prepare` after :meth:`_maybe_flip_or_reject` and BEFORE
        ``super().prepare()`` (the changelog-commit barrier). One-time per partition:

        1. produce the durable migration-done marker (changelog-first,
           confirm-or-raise) so any FUTURE cold rebuild is deterministic via the
           done-marker index-rebuild path;
        2. clear ``__ttl_adopt_pending__`` and set ``_adopt_provisional = False`` —
           the sweep re-enables and reclaims now-past adopted records (the
           corroborating flush's own sweep runs right after this hook).

        **The backup drop is DEFERRED.** The irreversible
        ``__ttl_adopt_backup__`` drop is NOT done here; it runs from
        :meth:`finalize_corroboration_teardown`, which the transaction calls ONLY
        after ``super().prepare()`` succeeds. If ``super().prepare()`` fails (e.g. a
        changelog producer error) the transaction is FAILED and the backup CF is
        left intact, so a subsequent rollback is still possible. A crash that
        interrupts the teardown is reconciled at the next open by
        :meth:`_finish_interrupted_corroboration` (the durable done-marker proves
        corroboration succeeded).
        """
        self._produce_migration_done_marker()
        batch = WriteBatch(raw_mode=True)
        batch.delete(
            TTL_ADOPT_PENDING_KEY, self.get_column_family_handle(METADATA_CF_NAME)
        )
        self._write(batch)
        self._adopt_provisional = False
        logger.info(
            "Corroborated v3.24.0 adoption at path=%s on a live ttl= write; "
            "produced the durable migration-done marker, cleared the pending "
            "marker, lifted sweep suppression (backup dropped after the commit "
            "barrier).",
            self._path,
        )

    def finalize_corroboration_teardown(self) -> None:
        """
        Deferred, post-commit-barrier teardown of a corroboration.

        Drops the reversible ``__ttl_adopt_backup__`` CF. The transaction invokes
        this ONLY after ``super().prepare()`` has succeeded, so an aborted prepare
        never destroys the backup and rollback stays possible until corroboration
        actually reaches the commit barrier. Idempotent: the open-time reconciliation
        (:meth:`_finish_interrupted_corroboration`) repeats the drop if a crash
        interrupts this step.
        """
        self._drop_local_cf_if_exists(TTL_ADOPT_BACKUP_CF_NAME)

    def _finish_interrupted_corroboration(self) -> None:
        """
        Complete a corroboration whose LOCAL teardown was
        interrupted (durable done-marker present, but the pending-marker delete
        and/or the backup drop did not finish before a crash). Deletes the surviving
        ``__ttl_adopt_pending__`` marker, drops ``__ttl_adopt_backup__``, and clears
        the runtime provisional flag so the TTL sweep is no longer suppressed. Only
        called at open when the done-marker is present, so it can never demote a
        genuinely-still-provisional (uncorroborated) store.
        """
        batch = WriteBatch(raw_mode=True)
        batch.delete(
            TTL_ADOPT_PENDING_KEY, self.get_column_family_handle(METADATA_CF_NAME)
        )
        self._write(batch)
        self._drop_local_cf_if_exists(TTL_ADOPT_BACKUP_CF_NAME)
        self._adopt_provisional = False
        logger.info(
            "Reconciled an interrupted v3.24.0 corroboration at path=%s: the durable "
            "migration-done marker is present but the pending marker survived a "
            "crash; cleared the pending marker, dropped the backup, lifted sweep "
            "suppression.",
            self._path,
        )

    def _rollback_provisional_adopt(self) -> None:
        """
        Roll back a PROVISIONAL cold-heuristic adoption (warm restart
        with ``QUIXSTREAMS_STATE_TTL_ROLLBACK=1``). Revert the store to legacy mode
        WITHOUT losing post-adoption data, then delete the flip flag +
        format-version marker + high-water + provisional marker, drop
        ``__ttl_index__`` and ``__ttl_adopt_backup__``, and set the runtime flags
        back to legacy. Idempotent and safe: it only runs when the provisional
        marker is present, so a corroborated store (no marker) and the sound
        warm-deterministic path (no marker/backup) are never touched.

        **Value-aware, not blind backup-restore.** After a provisional
        adoption the default CF holds a mix of (a) UNTOUCHED adopted originals —
        still byte-identical to the ``__ttl_adopt_backup__`` snapshot — and (b)
        POST-ADOPTION writes committed after the flip: updates to an adopted key, or
        brand-new keys that never existed pre-adoption. Every (b) value carries the
        8-byte stamp the flipped write path prepends. Blindly restoring every backup
        entry (the old behavior) both CLOBBERED updates with their stale
        pre-adoption value AND left new keys stamp-prefixed. Instead, per
        default-CF key:

        - current value == its backup entry -> UNTOUCHED: leave the pre-adoption
          bytes verbatim (byte-identical rollback for a false-positive legacy
          store);
        - otherwise (differs from the backup, or the key is absent from the backup)
          -> POST-ADOPTION write: strip the 8-byte stamp the framework added while
          flipped, which reconstructs exactly what a legacy store would have
          persisted for that write, so the latest committed value survives the
          rollback.

        A key DELETED post-adoption is simply absent from the default CF here, so it
        stays deleted (never resurrected from the backup).

        **Consequence for a GENUINE v3.24.0 store.** Keeping the untouched
        originals verbatim is the whole point on a falsely-adopted legacy store,
        but on a genuine one those bytes are real TTL stamps, so the rollback ends
        with live stamps under a legacy flag. That is deliberate ("keep this store
        legacy" is what the operator asked for) and is why ``__init__`` arms the
        legacy-read guard on the adoption artifacts this open found: a read of
        such a value raises :class:`StateMigrationError` naming the force-flip
        lever instead of handing ``8B||payload`` to the value deserializer. The
        arming happens in the SAME open as the rollback, because this method
        deletes the artifacts it acted on.
        """
        backup_cf = self.get_or_create_column_family(TTL_ADOPT_BACKUP_CF_NAME)
        default_cf = self.get_or_create_column_family("default")
        default_handle = self.get_column_family_handle("default")
        # Materialize both snapshots up front so the restore never writes to the
        # default CF while iterating it. Rollback is a rare, deliberate operator
        # action, so the transient full-key materialization is acceptable.
        backup = {
            bytes(cast(bytes, raw_key)): bytes(cast(bytes, value))
            for raw_key, value in backup_cf.items()
        }
        default_items = [
            (bytes(cast(bytes, raw_key)), bytes(cast(bytes, value)))
            for raw_key, value in default_cf.items()
        ]
        kept = 0
        reverted_puts: list[tuple[bytes, bytes]] = []
        for raw_key, current_value in default_items:
            original = backup.get(raw_key)
            if original is not None and current_value == original:
                # Untouched adopted original: its pre-adoption bytes are already on
                # disk verbatim — leave them (byte-identical rollback).
                kept += 1
                continue
            # Post-adoption write (update of an adopted key, or a brand-new key):
            # drop the 8-byte stamp the flipped write path prepended so the value
            # reads back as legacy user bytes rather than the stale backup or
            # stamp-prefixed garbage.
            #
            # Strip ONLY when the value actually carries a stamp. The same strict
            # validator the read path uses decides, because "differs from the
            # backup" does not imply "stamped": a value absent from the backup
            # snapshot can be a plain legacy value, and blindly removing eight
            # bytes destroys it -- json_dumps(1) is b'1', which would become b''.
            # That matters most here of all places: rollback is the mitigation for
            # a legacy store that was falsely adopted, and such a store is exactly
            # the one full of short un-stamped values.
            if _safe_decode_stamp(current_value) is None:
                logger.warning(
                    "Rollback at path=%s: a default-CF value carries no readable "
                    "TTL stamp; leaving it verbatim rather than stripping bytes "
                    "off a value that was never stamped.",
                    self._path,
                )
                kept += 1
                continue
            reverted_puts.append((raw_key, current_value[TTL_STAMP_BYTES:]))

        # Only the stamp-stripped post-adoption writes need rewriting; untouched
        # keys are already byte-identical on disk. Bounded chunks (no concurrent
        # write-while-iterate; the default CF is already fully materialized).
        chunk_size = self._legacy_backfill_chunk_size
        for i in range(0, len(reverted_puts), chunk_size):
            batch = WriteBatch(raw_mode=True)
            for raw_key, value in reverted_puts[i : i + chunk_size]:
                batch.put(raw_key, value, default_handle)
            self._write(batch)

        # Clear the flip / TTL metadata so the next open loads legacy mode.
        metadata_handle = self.get_column_family_handle(METADATA_CF_NAME)
        meta_batch = WriteBatch(raw_mode=True)
        meta_batch.delete(TTL_ENABLED_KEY, metadata_handle)
        meta_batch.delete(STATE_FORMAT_VERSION_KEY, metadata_handle)
        meta_batch.delete(TTL_HIGH_WATER_KEY, metadata_handle)
        meta_batch.delete(TTL_SWEEP_START_KEY, metadata_handle)
        meta_batch.delete(TTL_ADOPT_PENDING_KEY, metadata_handle)
        self._write(meta_batch)
        # The flag is gone from disk. Keep the memo honest so a later re-flip of
        # this same object re-asserts it in :meth:`write` (the store is legacy
        # from here, so nothing re-asserts it while the rollback stands).
        self._ttl_flag_persisted = False

        # Drop the TTL index + backup CFs.
        self._drop_local_cf_if_exists(TTL_INDEX_CF_NAME)
        self._drop_local_cf_if_exists(TTL_ADOPT_BACKUP_CF_NAME)

        self.uses_ttl_stamps = False
        self._adopt_provisional = False
        self._high_water_ms = None
        logger.warning(
            "Rolled back v3.24.0 adoption at path=%s (rollback lever); kept %d "
            "untouched original(s) byte-identical, stamp-stripped %d post-adoption "
            "write(s), reverted to legacy mode. If the adoption was CORRECT (a "
            "genuine v3.24.0 store), those untouched originals are still TTL "
            "stamps, so reading one now raises StateMigrationError naming %s "
            "rather than reaching the value deserializer.",
            self._path,
            kept,
            len(reverted_puts),
            TTL_FORCE_FLIP_ENV_VAR,
        )

    def _has_warm_ttl_artifacts(self) -> bool:
        """
        Warm-signal probe for a store whose ``__ttl_enabled__`` flag is absent.
        Any ONE of these LOCAL, TTL-only artifacts positively identifies a v3.24.0
        (preview) store — a genuine pre-TTL v3.23.6 store never runs any TTL code
        and so never creates any of them:

        - the ``__ttl_index__`` column family exists;
        - the metadata CF holds ``__ttl_format_version__`` or ``__ttl_high_water_ms__``.

        EXCLUSION (critical): a CURRENT-build store that crashed mid-migration also
        has ``__ttl_index__`` / markers but is NOT a v3.24.0 preview — it carries
        this-branch migration bookkeeping the preview predates
        (``__ttl_backfill_pending__`` / ``__ttl_backfill_stamped__`` /
        ``__ttl_system__`` CFs, or the ``__ttl_backfill_progress__`` cursor). Such a
        store must NOT be warm-flipped as a preview, so any of that bookkeeping
        vetoes the warm signal here.

        The vetoed store is NOT unowned: :meth:`_migration_artifacts_at_open` looks
        for exactly this bookkeeping and :meth:`_repair_unflagged_stamped_store`
        (case 5 of the open-time resolution) decides it, on stamp evidence sampled
        from the default CF -- unless the migration-done marker is present, in
        which case case 2 claims the store first and flips it without a sample.
        That ownership is load-bearing: without it this veto defers to the
        changelog-replay / ``complete_recovery`` path, which never runs for an
        offset-caught-up store whose flip flag is the thing that is missing --
        the store then opens legacy over stamped values and crash-loops on the
        first read.

        Cheap: one ``list_cf`` (already done at open by the ledger/marker snapshots)
        plus a few metadata point-gets. Only consulted on the legacy-at-open path.
        """
        cfs = self.list_column_families()
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        # Veto: this-branch migration bookkeeping means a current-build store
        # (possibly a crashed migration), never a v3.24.0 preview. Such a store is
        # handled by case 5 of the open-time resolution
        # (:meth:`_repair_unflagged_stamped_store`) — or, when its migration
        # already completed, by the done-marker flip in case 2 — not here.
        if (
            TTL_BACKFILL_PENDING_CF_NAME in cfs
            or TTL_BACKFILL_STAMPED_CF_NAME in cfs
            or TTL_SYSTEM_CF_NAME in cfs
            or metadata_cf.get(TTL_BACKFILL_PROGRESS_KEY, default=None) is not None
        ):
            return False
        if TTL_INDEX_CF_NAME in cfs:
            return True
        if metadata_cf.get(STATE_FORMAT_VERSION_KEY, default=None) is not None:
            return True
        if metadata_cf.get(TTL_HIGH_WATER_KEY, default=None) is not None:
            return True
        return False

    def _migration_artifacts_at_open(self) -> str:
        """
        Positive-ID probe for THIS-BRANCH legacy-TTL migration bookkeeping: the
        exact artifact set :meth:`_has_warm_ttl_artifacts` vetoes itself on, plus
        the live-backfill in-progress marker.

        Any ONE of them means "the current build ran (or started) a migration on
        this store": a genuine pre-TTL v3.23.6 store never executes any TTL code,
        and a v3.24.0 preview predates all of this bookkeeping. That makes the
        probe a sound discriminator for the repair in
        :meth:`_repair_unflagged_stamped_store`, which pairs it with value
        evidence before flipping anything.

        The in-progress marker is included even though ``_has_warm_ttl_artifacts``
        does not veto on it: it is the ONLY on-disk trace of a live backfill that
        died inside its first chunk's produce->commit window (see
        ``TTL_BACKFILL_IN_PROGRESS_KEY``), which is another shape that can leave
        stamped values behind an absent flip flag. It cannot make this case
        pre-empt the warm-preview case, because that one is evaluated first.

        Read-only: CF existence is itself a classification signal, so the probe
        never materializes a CF it merely looks for (the same
        never-create-on-a-read invariant as :meth:`_backfill_pending_has_any`).
        The metadata CF exists on every opened store, so reading it is not a
        signal.

        :return: a comma-separated, log-ready list of the artifacts found (a
            truthy string), or an empty string when the store carries none.
        """
        cfs = self.list_column_families()
        found = [
            cf_name
            for cf_name in (
                TTL_BACKFILL_PENDING_CF_NAME,
                TTL_BACKFILL_STAMPED_CF_NAME,
                TTL_SYSTEM_CF_NAME,
            )
            if cf_name in cfs
        ]
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        for key in (TTL_BACKFILL_PROGRESS_KEY, TTL_BACKFILL_IN_PROGRESS_KEY):
            if metadata_cf.get(key, default=None) is not None:
                found.append(key.decode())
        return ", ".join(found)

    def _v3240_adopt_artifacts_at_open(self) -> str:
        """
        Positive-ID probe for the bookkeeping a v3.24.0 PROVISIONAL ADOPTION
        leaves on this volume: the ``__ttl_adopt_backup__`` CF (the byte-identical
        restore source) and the ``__ttl_adopt_pending__`` marker. Only this
        build's adoption path writes either, so a pre-TTL v3.23.6 store and a
        stock v3.24.0 store can never carry them.

        Sibling of :meth:`_migration_artifacts_at_open`, kept SEPARATE from it on
        purpose. That probe answers "this build ran a legacy->TTL migration here",
        which is the evidence :meth:`_repair_unflagged_stamped_store` (case 5 of
        the open-time resolution) acts on and is exactly the set
        :meth:`_has_warm_ttl_artifacts` vetoes itself on -- so keeping this
        artifact set out of it is what preserves the case-4/case-5
        mutual-exclusivity-by-construction. Adoption bookkeeping proves something
        weaker and different: "this build decided the values on this volume are
        v3.24.0 stamps". That is no grounds to flip anything, but it IS grounds to
        arm the legacy-read guard once the rollback lever has turned the store
        legacy again, because :meth:`_rollback_provisional_adopt` deliberately
        leaves the untouched adopted originals byte-identical -- and for a GENUINE
        v3.24.0 store those bytes are still stamped.

        Consulted ONLY by the guard-arming snapshot in ``__init__``, which also
        requires the store to be legacy AFTER the resolution, so the normal
        provisional case (adopted and still flipped) is unaffected.

        Read-only: CF existence is itself the signal, so the probe never
        materializes the CF it looks for (the same never-create-on-a-read
        invariant as :meth:`_migration_artifacts_at_open`). The metadata CF exists
        on every opened store, so reading it is not a signal.

        :return: a comma-separated, log-ready list of the artifacts found (a
            truthy string), or an empty string when the store carries none.
        """
        found: list[str] = []
        if TTL_ADOPT_BACKUP_CF_NAME in self.list_column_families():
            found.append(TTL_ADOPT_BACKUP_CF_NAME)
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        if metadata_cf.get(TTL_ADOPT_PENDING_KEY, default=None) is not None:
            found.append(TTL_ADOPT_PENDING_KEY.decode())
        return ", ".join(found)

    def _sample_default_cf_stamp_evidence(
        self, sample_size: int = _STAMP_EVIDENCE_SAMPLE_SIZE
    ) -> _StampEvidence:
        """
        Sample up to ``sample_size`` ``default``-CF values in one bounded,
        byte-sorted forward scan and classify each one with the shared evidence
        rule :func:`_stamp_evidence_for`. See :class:`_StampEvidence` for what
        the counters mean and why the repair gates on UNANIMITY
        (``unanimously_stamped``) rather than on liveness.

        The reference clock is the open-time WALLCLOCK, not the event-time
        high-water: an unflagged store has no persisted high-water to load (that
        marker is written only by a flipped store, and a rollback deletes it), and
        this decision is about what the bytes on disk ARE, not about when a record
        expires. Only the plausibility window's upper bound uses it.

        Read-only, and never creates a CF: the ``default`` CF exists on every
        opened store.
        """
        default_cf = self.get_or_create_column_family("default")
        now_ms = self._now_ms()
        sampled = 0
        decoded = 0
        future_or_sentinel = 0
        stamped_count = 0
        bare_count = 0
        for _, value in default_cf.items():
            sampled += 1
            raw_value = cast(bytes, value)
            evidence = _stamp_evidence_for(raw_value, now_ms)
            if evidence == "stamped":
                stamped_count += 1
            elif evidence == "bare":
                bare_count += 1
            # ``decoded`` / ``future_or_sentinel`` are the logging-only counters
            # and stay on the RAW validator, so the log keeps describing the same
            # thing it did before the evidence rule tightened.
            raw_decoded = _safe_decode_stamp(raw_value)
            if raw_decoded is not None:
                decoded += 1
                stamp, _ = raw_decoded
                if stamp == SENTINEL_NEVER or stamp > now_ms:
                    future_or_sentinel += 1
            if sampled >= sample_size:
                break
        return _StampEvidence(
            sampled=sampled,
            decoded=decoded,
            future_or_sentinel=future_or_sentinel,
            stamped=stamped_count,
            bare=bare_count,
        )

    def _interrupted_migration_signals(self) -> str:
        """
        Log-ready list of the on-disk signals that prove a legacy-TTL migration
        ALREADY STAMPED VALUES ON THIS VOLUME, is NOT still in flight, and never
        recorded itself as finished. Paired with
        :attr:`_StampEvidence.mixed_stamped` by
        :meth:`_repair_unflagged_stamped_store` to tell a HALF-DONE migration
        apart from a genuinely legacy store whose values coincidentally decode as
        stamps:

        - a non-empty ``__ttl_backfill_stamped__`` ledger — chunks of a live
          :meth:`backfill_legacy_records` that committed locally, or crash-window
          chunks re-ledgered from the changelog by
          :meth:`recover_from_changelog_message`. This is the signal the
          ledger-driven resume in :meth:`complete_recovery` then drives off;
        - a non-empty ``__ttl_index__`` — this store ran TTL-mode stamping here
          even though its flip flag is gone. This is what covers an interrupted
          MIXED-CHANGELOG completion, which arms no live-backfill bookkeeping at
          all: the replay flipped the store, indexed the header-true records and
          censused the header-absent leftovers, and only the flip flag went
          missing. It is strictly WEAKER evidence than case 4 of the open-time
          resolution already acts on — that case flips an unflagged store on the
          mere EXISTENCE of this CF, with no value sample whatsoever — so
          refusing a half-stamped store whose index is POPULATED would be
          incoherent.

        Both are ``LOCAL_ONLY`` facts about THIS volume, so a fresh-volume cold
        restore carries neither and the cold classification path
        (``complete_recovery`` BRANCH B) is untouched by this rule.

        **The ``__ttl_backfill_in_progress__`` marker VETOES the whole set.**
        It is armed by EVERY chunked ``legacy_records_ttl`` backfill
        in its own commit before the first chunk is produced, and cleared only
        once the last chunk has committed, so while it is on disk this store is
        not an ORPHANED half-done migration: its owner is the ordinary lazy path,
        where the next ``ttl=`` write re-enters :meth:`backfill_legacy_records`,
        resumes from the cursor/ledger and flips at the COMPLETING write.
        Flipping at open pre-empts that owner and corrupts the resume — a plain
        (no-``ttl=``) write landing before it would be stamped with the
        never-expire sentinel instead of the backfill's expiry, and the
        completing backfill never triggers because the store no longer opens
        legacy. The marker also adds no discriminating
        power here: a MIXED sample means stamped values are already on disk on
        this volume, which for a live backfill means at least one chunk
        COMMITTED, and every committed chunk writes BOTH the ledger and the
        index. The marker-only shape — a crash inside the first chunk's
        produce→commit window — leaves the local ``default`` CF wholly
        un-stamped, i.e. unanimously unstamped and never mixed, so the marker
        could only ever fire this gate for a backfill that is still resumable.

        Read-only: every sub-probe treats an absent CF as its empty answer
        without creating it. Only reached for a MIXED sample, so the 99% legacy
        path pays nothing.

        :return: a comma-separated, log-ready list of the signals found (a truthy
            string), or an empty string when the store carries none — including
            when a live backfill is still in flight.
        """
        if self._backfill_in_progress():
            return ""
        found: list[str] = []
        if self._live_backfill_ledger_has_any():
            found.append(f"non-empty {TTL_BACKFILL_STAMPED_CF_NAME}")
        if self._ttl_index_has_any():
            found.append(f"non-empty {TTL_INDEX_CF_NAME}")
        return ", ".join(found)

    def _repair_unflagged_stamped_store(self, artifacts: str, forced: bool) -> bool:
        """
        Repair a store that holds TTL-stamped values while its ``__ttl_enabled__``
        flag is absent: flip it into TTL mode and PERSIST the flip.

        **The crash this fixes.** A store carrying interrupted-migration
        bookkeeping without the flip flag was owned by NO code path.
        :meth:`_has_warm_ttl_artifacts` deliberately vetoes itself on that
        bookkeeping (it proves "current build", never "v3.24.0 preview") and
        deferred the decision to :meth:`complete_recovery` -- but
        ``complete_recovery`` only runs for a partition the ``RecoveryManager``
        flagged via ``RecoveryPartition.needs_recovery_check``, and the
        incomplete-migration term of that check
        (:meth:`has_incomplete_ttl_migration`) short-circuits on
        ``uses_ttl_stamps``, i.e. on the very flag that is missing. An
        offset-caught-up store therefore opened in legacy mode over stamped
        values, and the first ``state.get()`` handed ``8B||json`` verbatim to the
        value deserializer, which raised ``StateSerializationError`` on every
        restart -- a crash loop with no recovery pass and no way out.

        **Why flipping here is sufficient.** The flip hands the store back to the
        existing owners, in order:

        1. ``uses_ttl_stamps`` is True for the rest of this process, so every
           ``default``-CF read strips its stamp instead of crashing;
        2. :meth:`_stamp_flip_metadata` persists flag + format marker, so the
           repair survives a restart and is idempotent -- the next open loads the
           flag and never re-enters this method;
        3. :meth:`has_incomplete_ttl_migration` now answers True whenever leftover
           bookkeeping remains, which forces ``needs_recovery_check`` True, which
           makes ``RecoveryManager.assign_partition`` PAUSE every assigned
           partition and run ``complete_recovery`` inside ``_recovery_loop``
           BEFORE ``do_recovery`` resumes any data partition. The leftover census
           is therefore stamped by the existing recovery-completion backfill with
           the live stream stopped -- no second stamping path, and no changelog
           produce outside the recovery loop.

        **Evidence gate: UNANIMITY, not liveness.** ``forced=False`` (the
        automatic, artifact-driven entry) requires EVERY sampled ``default``-CF
        value to be a TTL stamp under the shared rule
        (:func:`_stamp_evidence_for`): an in-window expiry or the sentinel, plus a
        NON-EMPTY payload after the 8-byte prefix. Bookkeeping alone proves TTL
        code RAN, not that the bytes on disk are stamped (a discarded census, or a
        rollback that restored genuine legacy bytes, leaves identical bookkeeping
        behind), so a single counter-example refuses the flip and keeps the store
        byte-identical -- the safe direction, because a missed repair raises an
        actionable error on read (see
        ``RocksDBPartitionTransaction._get_bytes``) whereas a wrong flip strips
        eight bytes off every value.

        **The one exception: a HALF-DONE migration.** A MIXED
        sample — some values ARE stamps, some are genuine legacy, none is
        ``bare`` (:attr:`_StampEvidence.mixed_stamped`) — is exactly what a
        migration interrupted PART-WAY through its own store looks like, and
        refusing it strands the store: its stamped half is unreadable in legacy
        mode (the guard raises) and its un-stamped half can never be finished.
        Such a sample flips, but ONLY when the store also carries on-disk proof
        that a TTL migration stamped values on THIS volume AND is no longer in
        flight — a non-empty ``__ttl_backfill_stamped__`` ledger or a non-empty
        ``__ttl_index__``, with the ``__ttl_backfill_in_progress__`` marker
        ABSENT (:meth:`_interrupted_migration_signals`). With neither signal, a
        mixed sample is read as a legacy store whose values coincidentally decode
        in-window and stays REFUSED. With the marker still armed the
        store is not orphaned at all: an in-flight chunked ``legacy_records_ttl``
        backfill owns it and flips it at its own completing write, so flipping at
        open would pre-empt and corrupt that resume. Bookkeeping alone
        still never suffices: the signals are about VALUES this volume stamped,
        not about a migration having been attempted.

        The flip hands such a store to the completion owners exactly as above,
        and neither of them can double-wrap it: a non-empty ledger routes
        ``complete_recovery`` into :meth:`_resume_interrupted_live_backfill`
        (ordered ABOVE the BRANCH A/B split), which stamps only the ledger
        complement; with no ledger the leftover census is re-judged by BRANCH B —
        this repair deliberately leaves ``_ttl_flag_repaired_at_open`` True, so
        the census is DISCARDED rather than uniformly wrapped, and its records
        stay readable (an un-stamped value reads back raw) and never-expiring.
        Non-destructive beats complete.

        Whether any sampled stamp is still LIVE is irrelevant to this gate and
        used only in the log line. Gating on liveness refuses exactly the stores
        that must flip: a store fully migrated by v3.24.0 with a 120 s TTL and
        cold-started two minutes later samples 256/256 valid stamps with none of
        them live, so it would open in legacy mode over stamped values and need
        the force-flip lever to start at all. The legacy ``set_bytes()`` dedup
        shape liveness would screen out (bare 8-byte epoch-ms values, all past)
        is excluded by the non-empty-payload requirement instead, which also
        closes the mirror-image FALSE POSITIVE liveness allows: a bare 8-byte
        value whose integer happens to be future-dated would otherwise count as
        live stamp evidence and flip a genuinely legacy store.

        The gate is NOT the last line of defence for a COMPLETED migration. A
        store whose migration-done marker is on disk is claimed earlier, by case
        2 of the open-time resolution, and flipped without any sample: the marker
        is durable proof that every value here is stamped.

        ``forced=True`` is the ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP`` /
        ``RocksDBOptions.ttl_force_flip`` lever: an explicit operator decision,
        so it flips UNCONDITIONALLY -- whatever the sample says, whatever
        bookkeeping is or is not on disk, and even on an empty default CF -- and
        only WARNs when the live-stamp evidence is missing. It applies to ANY
        unflagged store, not just one whose bookkeeping is gone: case 3 of the
        open-time resolution runs it ahead of BOTH inference-based cases,
        precisely because an operator instruction must not be outvoted by a
        heuristic sample (see that block for the production failure that proved
        it).

        :param artifacts: log-ready list of the bookkeeping found
            (:meth:`_migration_artifacts_at_open`); empty on the forced path.
        :param forced: whether the operator lever, rather than on-disk
            bookkeeping, triggered the repair.
        :return: True if the partition was flipped.
        """
        evidence = self._sample_default_cf_stamp_evidence()
        # §5.2.1 — a MIXED sample is legitimate half-done-migration evidence, but
        # only alongside proof that a TTL migration stamped values on THIS volume
        # AND is no longer in flight (an armed __ttl_backfill_in_progress__
        # marker vetoes: that store belongs to the lazy chunked-backfill resume,
        # which flips at its completing write). Probed for a mixed sample ONLY: a
        # unanimous sample decides on its own, a bare-value sample must stay
        # refused whatever bookkeeping is present, and the forced path needs no
        # evidence at all.
        interrupted_signals = ""
        if not forced and evidence.mixed_stamped:
            interrupted_signals = self._interrupted_migration_signals()
        if not forced and not (evidence.unanimously_stamped or interrupted_signals):
            # Explain a MIXED refusal: either a chunked backfill is still in
            # flight and OWNS the completion (no operator action, and the lever
            # would actively break it), or the refusal is one on-disk fact away
            # from a resume and the operator must see which fact was absent.
            mixed_note = ""
            if evidence.mixed_stamped:
                if self._backfill_in_progress():
                    mixed_note = (
                        " The sample is MIXED (some values ARE stamps and none is "
                        "a bare 8-byte value) because a chunked legacy_records_ttl "
                        "backfill is STILL IN FLIGHT on this volume: the durable "
                        "__ttl_backfill_in_progress__ marker is armed, so this is "
                        "an interrupted backfill that can still resume, NOT an "
                        "orphaned half-done migration. Staying legacy is required "
                        "here -- the next ttl= write resumes the backfill from its "
                        "cursor and flips the store at the COMPLETING write, which "
                        "is the only place the remaining records get the right "
                        "expiry. Do NOT set the force-flip lever for this shape: "
                        "flipping now stops the store from looking legacy, the "
                        "resume never triggers, and plain writes arriving "
                        "meanwhile are stamped never-expire instead."
                    )
                else:
                    mixed_note = (
                        " The sample is MIXED (some values ARE stamps and none is "
                        "a bare 8-byte value), which is also what a HALF-DONE "
                        "migration looks like -- but this store carries NEITHER "
                        "signal that would prove one stamped values here: no "
                        "non-empty __ttl_backfill_stamped__ ledger and no "
                        "non-empty __ttl_index__. It is therefore read as a legacy "
                        "store whose values coincidentally decode in-window; a "
                        "mixed sample with EITHER of those two, and no in-flight "
                        "__ttl_backfill_in_progress__ marker, resumes the "
                        "migration instead."
                    )
            logger.warning(
                "State store at path=%s carries interrupted legacy-TTL migration "
                "bookkeeping (%s) but no __ttl_enabled__ flag, and its default CF "
                "does NOT sample as uniformly TTL-stamped: %d of %d sampled "
                "value(s) are TTL stamps (%d are bare 8-byte values with no "
                "payload -- the legacy set_bytes() dedup shape; %d decoded as a "
                "plausible stamp at all). NOT flipping it: on a genuinely legacy "
                "store that would strip 8 bytes off every read and let the sweep "
                "delete every record. The store stays in legacy mode and every "
                "value reads back byte-identical.%s If this store really is "
                "TTL-migrated, set %s=1 and restart to force the flip.",
                self._path,
                artifacts,
                evidence.stamped,
                evidence.sampled,
                evidence.bare,
                evidence.decoded,
                mixed_note,
                TTL_FORCE_FLIP_ENV_VAR,
            )
            return False
        self.uses_ttl_stamps = True
        self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        self._stamp_flip_metadata()
        if forced:
            logger.info(
                "Forced TTL mode at path=%s by %s=1: persisted the __ttl_enabled__ "
                "flag on a store that had none (%d of %d sampled default-CF "
                "value(s) are TTL stamps, %d of them still live). Any leftover "
                "migration bookkeeping is completed by the recovery pass before "
                "live processing resumes.",
                self._path,
                TTL_FORCE_FLIP_ENV_VAR,
                evidence.stamped,
                evidence.sampled,
                evidence.future_or_sentinel,
            )
            if not evidence.unanimously_stamped:
                logger.warning(
                    "Forced TTL mode at path=%s but only %d of the %d sampled "
                    "default-CF value(s) are TTL stamps (%d bare 8-byte values, %d "
                    "decoded as a plausible stamp at all). If this store is "
                    "actually legacy, unset %s and restart: un-stamped values "
                    "still read back raw through the warn-once fail-safe rather "
                    "than being truncated, but every new write is stamped from now "
                    "on.",
                    self._path,
                    evidence.stamped,
                    evidence.sampled,
                    evidence.bare,
                    evidence.decoded,
                    TTL_FORCE_FLIP_ENV_VAR,
                )
        elif interrupted_signals:
            logger.info(
                "Resuming an INTERRUPTED legacy-TTL migration at path=%s: found "
                "migration bookkeeping (%s), no __ttl_enabled__ flag, a MIXED "
                "default CF -- %d of %d sampled value(s) are ALREADY TTL stamps, "
                "%d are not yet -- and on-disk proof that a TTL migration stamped "
                "values on this volume (%s) with NO chunked backfill still in "
                "flight (no __ttl_backfill_in_progress__ marker, so no lazy "
                "resume owns the completion). That is a migration caught "
                "half-way and orphaned, not a legacy store and not a resumable "
                "backfill, so TTL mode resumes here and the flip is persisted. "
                "The remaining un-stamped records are handled by the "
                "recovery pass before live processing resumes: the ledger-based "
                "resume stamps exactly the not-yet-stamped complement (ledger "
                "members are excluded from its census, and the backfill's "
                "skip-already-stamped guard leaves a stamped value "
                "byte-identical, so nothing is double-wrapped). When no ledger "
                "survives, the leftover census is DISCARDED rather than wrapped "
                "and those records stay readable (an un-stamped value reads back "
                "raw) and never-expiring.",
                self._path,
                artifacts,
                evidence.stamped,
                evidence.sampled,
                evidence.sampled - evidence.stamped,
                interrupted_signals,
            )
        else:
            logger.info(
                "Repaired an interrupted legacy-TTL migration at path=%s: found "
                "migration bookkeeping (%s) and a default CF that samples as "
                "uniformly TTL-stamped (%d of %d sampled value(s), %d of them "
                "still live), but no __ttl_enabled__ flag. Resuming TTL mode and "
                "persisting the flip; the leftover census is completed by the "
                "recovery pass before live processing resumes.",
                self._path,
                artifacts,
                evidence.stamped,
                evidence.sampled,
                evidence.future_or_sentinel,
            )
            if evidence.future_or_sentinel == 0:
                logger.info(
                    "The repaired store at path=%s holds NO live stamp: all %d "
                    "sampled value(s) carry an expiry already in the past, which "
                    "is the normal shape of a short-TTL store restarted after "
                    "more than one TTL window. Liveness is not evidence -- the "
                    "flip is decided on the stamps being stamps -- so the store "
                    "resumes TTL mode and the bounded sweep reclaims the expired "
                    "records once the event-time high-water passes their stamps.",
                    self._path,
                    evidence.sampled,
                )
        # The ``__ttl_index__`` CF is LOCAL_ONLY, so it can be absent (fresh
        # volume) or dropped (a rollback drops it) while the default CF holds
        # stamped values. Rebuild it verbatim from those stamps so the repaired
        # records can still expire; a no-op when the index is already populated,
        # which is the common mid-migration case.
        self._rebuild_index_from_default_cf()
        return True

    def _load_adopt_pending_flag(self) -> bool:
        """Whether the ``__ttl_adopt_pending__`` provisional-adoption marker is set
        on disk (metadata CF). Present == the store was cold-adopted provisionally
        and is not yet corroborated (sweep suppressed, backup live)."""
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        return metadata_cf.get(TTL_ADOPT_PENDING_KEY, default=None) is not None

    def _backfill_in_progress(self) -> bool:
        """Whether the durable ``__ttl_backfill_in_progress__`` marker is set on
        disk (metadata CF). Present == a live
        :meth:`backfill_legacy_records` armed it before its first chunk reached
        the changelog and has not cleared it, so chunks may be durable on the
        changelog while nothing has committed locally yet.

        Reads the ``__metadata__`` CF unguarded (parity with
        :meth:`_load_adopt_pending_flag` / :meth:`_load_ttl_enabled_flag`): every
        opened store already has it and, unlike the TTL bookkeeping CFs, its mere
        existence is NOT a classification signal, so this probe cannot perturb
        :meth:`_has_warm_ttl_artifacts`."""
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        return metadata_cf.get(TTL_BACKFILL_IN_PROGRESS_KEY, default=None) is not None

    def _set_backfill_in_progress(self, in_progress: bool) -> None:
        """Arm (``True``) or clear (``False``) the durable
        ``__ttl_backfill_in_progress__`` marker in its own committed batch.

        Committed through the raw ``self._db.write`` rather than :meth:`_write`
        on purpose: :meth:`_write` is the per-CHUNK commit seam of
        :meth:`backfill_legacy_records` — its call sequence during a backfill IS
        the chunk-commit sequence — and this marker is not a chunk. It is a
        pre-flight / teardown bookkeeping write that must land independently of,
        and outside, any chunk commit.

        Both directions are idempotent: re-arming an armed marker is a no-op put,
        clearing an absent one is a no-op delete."""
        batch = WriteBatch(raw_mode=True)
        metadata_handle = self.get_column_family_handle(METADATA_CF_NAME)
        if in_progress:
            batch.put(TTL_BACKFILL_IN_PROGRESS_KEY, b"\x01", metadata_handle)
        else:
            batch.delete(TTL_BACKFILL_IN_PROGRESS_KEY, metadata_handle)
        self._db.write(batch)

    def _count_backfill_pending(self) -> int:
        """Count keys currently in the ``__ttl_backfill_pending__`` census CF."""
        pending_cf = self.get_or_create_column_family(TTL_BACKFILL_PENDING_CF_NAME)
        count = 0
        for _ in pending_cf.keys():
            count += 1
        return count

    def _backfill_pending_has_any(self) -> bool:
        """Cheap "is the pending census non-empty" probe: short-circuits on the
        first key instead of counting the whole CF.

        Read-only: an absent ``__ttl_backfill_pending__`` CF means an empty
        census, WITHOUT materializing the CF. Invariant: a probe must never
        create what it probes — CF existence is itself a classification signal
        (:meth:`_has_warm_ttl_artifacts` treats the migration-bookkeeping CFs as
        proof of current-build migration activity), so the CF is created only
        where the census is actually written (the recovery census / completion
        write sites)."""
        if TTL_BACKFILL_PENDING_CF_NAME not in self.list_column_families():
            return False
        pending_cf = self.get_or_create_column_family(TTL_BACKFILL_PENDING_CF_NAME)
        for _ in pending_cf.keys():
            return True
        return False

    def _live_backfill_ledger_has_any(self) -> bool:
        """Cheap "is the live-backfill stamped-ledger non-empty" probe:
        short-circuits on the first key instead of counting the whole CF. Mirrors
        :meth:`_backfill_pending_has_any` but scans the
        ``__ttl_backfill_stamped__`` ledger — the durable resume cursor of an
        interrupted in-place :meth:`backfill_legacy_records`.

        Read-only: an absent ledger CF means an empty ledger, WITHOUT
        materializing the CF (same never-create-on-a-read invariant as the
        pending probe — CF existence is a classification signal). The ledger CF
        is created only by the backfill / replay-ledgering write sites."""
        if TTL_BACKFILL_STAMPED_CF_NAME not in self.list_column_families():
            return False
        ledger_cf = self.get_or_create_column_family(TTL_BACKFILL_STAMPED_CF_NAME)
        for _ in ledger_cf.keys():
            return True
        return False

    def _ttl_index_has_any(self) -> bool:
        """Cheap "does the local ``__ttl_index__`` hold at least one ENTRY" probe:
        short-circuits on the first key instead of counting the CF. Mirrors
        :meth:`_backfill_pending_has_any`.

        An index ENTRY is written only by TTL-mode code that stamped a value on
        THIS volume — the per-write index put, a header-true changelog replay,
        the live backfill, or an index rebuild — and the CF is ``LOCAL_ONLY``,
        never produced to the changelog. A genuine pre-TTL v3.23.6 store, and a
        cold restore of a stock v3.24.0 changelog (whose records carry neither
        the ``__ttl_stamped__`` header nor index records), therefore both open
        with it absent or empty. That is what makes a NON-EMPTY index one of the
        interrupted-migration signals (:meth:`_interrupted_migration_signals`).

        Read-only: an absent index CF means an empty index, WITHOUT materializing
        the CF (the same never-create-on-a-read invariant as the pending / ledger
        probes — CF existence is a classification signal in
        :meth:`_has_warm_ttl_artifacts`)."""
        if TTL_INDEX_CF_NAME not in self.list_column_families():
            return False
        index_cf = self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        for _ in index_cf.keys():
            return True
        return False

    def _has_local_migration_done_marker(self) -> bool:
        """Whether the durable "migration done" marker is present on disk in the
        replicated ``__ttl_system__`` CF. Its presence means the
        migration completed, so nothing is left to finish.

        Read-only: an absent ``__ttl_system__`` CF means no marker, WITHOUT
        materializing the CF (never-create-on-a-read invariant — CF existence is
        a classification signal in :meth:`_has_warm_ttl_artifacts`). The CF is
        created only where the marker is written / replayed."""
        if TTL_SYSTEM_CF_NAME not in self.list_column_families():
            return False
        system_cf = self.get_or_create_column_family(TTL_SYSTEM_CF_NAME)
        return system_cf.get(TTL_MIGRATION_DONE_KEY, default=None) is not None

    def has_incomplete_ttl_migration(self) -> bool:
        """
        Whether a durably-recorded legacy-TTL migration is flipped-but-unfinished
        and must be completed by :meth:`complete_recovery`. Consulted by
        ``RecoveryPartition.needs_recovery_check`` so an
        offset-caught-up restart (``highwater-1 == offset``) still runs the
        completion pass instead of stranding the leftover legacy records.

        True iff ALL of:

        - the partition is flipped into TTL mode (``uses_ttl_stamps`` loaded True
          at open, or set True there by :meth:`_repair_unflagged_stamped_store` --
          the cheap gate that no-ops the 99% legacy path). The repair path matters:
          flipping an unflagged store at open is what makes this probe answer True
          and so forces the recovery pass that completes its migration with the
          data partitions paused;
        - no durable "migration done" marker exists (else the migration is done);
        - AND any completion track still has work:
          - the ``__ttl_backfill_in_progress__`` metadata marker is set: a live
            :meth:`backfill_legacy_records` armed it BEFORE its first chunk's
            produce and never cleared it. A crash inside that FIRST chunk's
            produce→commit window leaves BOTH CF-based tracks empty — the ledger
            only becomes non-empty once a chunk commits locally, and the
            never-produced leftovers never replay and so never enter the census —
            while the replayed chunk still flips the store store-wide. Without
            this marker that strand is invisible to every completion track; OR
          - the ``__ttl_backfill_pending__`` census holds ≥1 leftover key (the
            recovery-completion / MIXED-changelog track); OR
          - the ``__ttl_backfill_stamped__`` ledger holds ≥1 key: an
            interrupted *live* backfill that flipped via changelog replay but
            never wrote its done-marker. Its leftovers live below the replayed
            offset range (never censused), so the pending census can be empty
            while the migration is genuinely unfinished — the ledger's presence
            is what forces the offset-caught-up second restart to run the resume
            (:meth:`_resume_interrupted_live_backfill`).

        Ordered cheapest-first with short-circuits: a legacy store returns on the
        first check with no CF scans; the in-progress marker (a single metadata
        point-get) is probed before either CF scan, then pending, then the ledger
        (any one satisfies the OR).

        Read-only end to end: every sub-probe treats an absent bookkeeping CF
        (``__ttl_system__`` / ``__ttl_backfill_pending__`` /
        ``__ttl_backfill_stamped__``) as its empty/False answer without creating
        it, so probing a store with no migration activity leaves it
        byte-identical (CF existence is a classification signal elsewhere). The
        marker probe reads ``__metadata__``, which every opened store already has
        and whose existence is not a classification signal.
        """
        if not self.uses_ttl_stamps:
            return False
        if self._has_local_migration_done_marker():
            return False
        return (
            self._backfill_in_progress()
            or self._backfill_pending_has_any()
            or self._live_backfill_ledger_has_any()
        )

    def _max_index_stamp_ms(self) -> Optional[int]:
        """
        Return the maximum expiry stamp among the on-disk ``__ttl_index__``
        entries, or ``None`` if the index is empty.

        Used to derive a survivor expiry for a config-absent completion that had
        NO replay this session (the offset-caught-up restart): with nothing
        replayed, ``_recovery_max_survivor_expiry_ms`` is unset, so the on-disk
        index — one entry per surviving non-sentinel record — is the only
        remaining evidence of the cohort's expiry window. Index keys are
        big-endian-stamp-prefixed, so the LAST key carries the largest stamp; we
        scan backwards and return the first decodable entry (a bounded walk past
        any trailing undecodable junk), falling back to a full forward max scan if
        the backwards seek is unsupported.
        """
        index_cf = self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        try:
            for raw_key in index_cf.keys(backwards=True):
                try:
                    stamp, _ = decode_index_key(cast(bytes, raw_key))
                except ValueError:
                    continue
                return stamp
            return None
        except TypeError:
            # ``keys(backwards=...)`` unsupported on this rocksdict build — fall
            # back to a forward max scan (correct, just O(n)).
            last_stamp: Optional[int] = None
            for raw_key in index_cf.keys():
                try:
                    stamp, _ = decode_index_key(cast(bytes, raw_key))
                except ValueError:
                    continue
                if last_stamp is None or stamp > last_stamp:
                    last_stamp = stamp
            return last_stamp

    def _log_backfill_flush_progress(self, outstanding: int, slice_no: int) -> None:
        """
        Per-slice DEBUG progress line for :meth:`_flush_backfill_changelog`
        (``slice_no`` is 1-based, supplied by the shared flush helper).
        """
        logger.debug(
            "TTL backfill changelog flush progress: %d outstanding after "
            "slice %d (path=%s)",
            outstanding,
            slice_no,
            self._path,
        )

    def _flush_backfill_changelog(
        self,
        changelog_producer: Optional[ChangelogProducer],
        phase: MigrationDeliveryPhase,
    ) -> None:
        """
        Confirm a backfill / recovery-completion chunk's changelog delivery via
        the shared progress-based bounded flush loop
        (:func:`quixstreams.state.base.migration_flush.confirm_migration_delivery`,
        also used by the memory backend's
        ``_confirm_migration_delivery_or_raise``) and map any non-confirmed
        verdict onto :class:`ChangelogFlushError`.

        Callers MUST invoke this AFTER producing a chunk's stamped records and
        BEFORE committing the chunk's local ``WriteBatch``: the stamped chunk has
        to be durably on the changelog before its stamps land locally, else a
        crash would leave the local store ahead of the changelog and a peer
        rebuild would diverge.

        The loop flushes in ``_BACKFILL_CHANGELOG_FLUSH_SLICE_S`` slices, up to
        ``_BACKFILL_CHANGELOG_FLUSH_MAX_SLICES`` of them, and bases the stall
        decision on this phase's ``produced - acked`` counters rather than
        the shared producer's GLOBAL queue depth — see the helper's module
        docstring for the full decision table (per-phase vs global
        accounting, the drained-but-unacked failure signature, the non-int
        "indeterminate" test-double return). The timeout measures *lack of
        progress*, not *total time*, so it is robust to a large
        ``legacy_backfill_chunk_size``. The flush routes through the migration
        path (the dedicated non-transactional producer under exactly-once, else
        the main producer), so a confirmed flush means durable BEFORE the
        caller's local commit.

        :param phase: the :class:`MigrationDeliveryPhase` whose records were
            produced above — REQUIRED, with no default. A defaulted fresh phase
            would report ``produced == 0`` for an un-migrated caller, which on a
            drained queue confirms unconditionally and would silently disable
            changelog-first for that caller.
        """
        outcome = confirm_migration_delivery(
            changelog_producer,
            # A live (re-read per slice) view of this phase's delivery
            # accounting: the acked counter is mutated by the delivery
            # callbacks that each ``flush()`` slice serves.
            counters=phase.counters,
            # Read from this module's globals at CALL time (not captured at
            # import time / as defaults): tests monkeypatch them on this module
            # to shrink the loop.
            slice_timeout_s=_BACKFILL_CHANGELOG_FLUSH_SLICE_S,
            max_slices=_BACKFILL_CHANGELOG_FLUSH_MAX_SLICES,
            on_slice_progress=self._log_backfill_flush_progress,
        )
        verdict = outcome.verdict
        if verdict is MigrationFlushVerdict.CONFIRMED:
            return
        if verdict is MigrationFlushVerdict.INDETERMINATE:
            # A non-int flush return (unconfigured test double / a producer with
            # no delivery accounting): do not block the local commit
            # (pre-existing "flush and proceed" behavior).
            return
        if verdict is MigrationFlushVerdict.DRAINED_UNACKED:
            raise ChangelogFlushError(
                f"{outcome.outstanding} "
                f"legacy-TTL backfill changelog record(s) drained from the "
                f"shared producer queue WITHOUT delivery confirmation (a "
                f"failed delivery never acks) at path={self._path}; aborting "
                f"before the local commit so the local store never gets "
                f"ahead of the changelog."
            )
        if verdict is MigrationFlushVerdict.NO_PROGRESS:
            raise ChangelogFlushError(
                f"{outcome.outstanding} legacy-TTL backfill changelog record(s) "
                f"made no delivery progress in a full "
                f"{_BACKFILL_CHANGELOG_FLUSH_SLICE_S}s "
                f"slice at path={self._path}; aborting before the local commit "
                f"so the local store never gets ahead of the changelog."
            )
        # SLICES_EXHAUSTED: the runaway cap was hit while still progressing.
        raise ChangelogFlushError(
            f"legacy-TTL backfill changelog still has {outcome.outstanding} "
            f"undelivered "
            f"record(s) after {_BACKFILL_CHANGELOG_FLUSH_MAX_SLICES} × "
            f"{_BACKFILL_CHANGELOG_FLUSH_SLICE_S}s slices at path={self._path}; "
            f"aborting before the local commit so the local store never gets "
            f"ahead of the changelog."
        )

    def _discard_backfill_pending(self) -> None:
        """
        Drop the ``__ttl_backfill_pending__`` census CF wholesale (a hygiene
        cleanup).

        Called from :meth:`complete_recovery` when no ``__ttl_stamped__`` record
        was replayed this session: the class-level census gate may have PUT
        header-absent legacy keys into the pending CF (MIXED detection must census
        before it can tell stamped from legacy), but with no completion pass those
        entries are orphans. Dropping the whole CF is O(1) versus O(pending) per-
        key deletes — the right choice for a large pure-legacy store where every
        replayed record was censused. Safe because the pending CF is not consulted
        again in this partition's lifetime: a pure-legacy store's later live
        backfill uses the separate ``__ttl_backfill_stamped__`` ledger, and
        recovery-completion does not re-run.
        """
        self._drop_local_cf_if_exists(TTL_BACKFILL_PENDING_CF_NAME)

    def _drop_local_cf_if_exists(self, cf_name: str) -> None:
        """
        Drop a local-only bookkeeping CF if it exists, evicting it from the CF /
        handle caches so a later :meth:`get_or_create_column_family` recreates it
        empty. Never raises: a cleanup failure must not fail recovery or open.
        """
        try:
            if cf_name in self._db.list_cf(self._path):
                self._db.drop_column_family(cf_name)
        except Exception:
            logger.warning(
                "Failed to drop local bookkeeping CF %s at %s; leaving it in "
                "place (harmless, never consulted after this point).",
                cf_name,
                self._path,
                exc_info=True,
            )
        finally:
            self._cf_cache.pop(cf_name, None)
            self._cf_handle_cache.pop(cf_name, None)

    def _cleanup_completed_backfill_bookkeeping(self) -> None:
        """
        One-time post-migration cleanup, run on the first open of a partition
        that is already flipped into TTL mode. An in-place live backfill
        (:meth:`backfill_legacy_records`) leaves dead artifacts behind: the
        ``__ttl_backfill_stamped__`` ledger CF, the ``__ttl_backfill_progress__``
        counter and — only when it died before its first chunk committed — the
        ``__ttl_backfill_in_progress__`` marker (a clean finish clears that one
        itself). Once the migration is genuinely done the backfill never re-runs,
        so none of them is ever consulted again; drop them so a migrated store
        carries no lasting overhead (parallels the pending-CF hygiene on the
        recovery path).

        Gated FIRST on the durable "migration done" marker: a flipped store
        may be an *interrupted* live backfill whose flip landed via changelog
        replay while un-stamped legacy leftovers remain (no done-marker yet). Such
        a store MUST keep its resume ledger + progress so
        :meth:`complete_recovery` can finish the migration
        (:meth:`_resume_interrupted_live_backfill`) — dropping them here would
        permanently strand the leftovers. So we return early (keep everything)
        whenever the done-marker is absent; only a genuinely-completed migration
        (marker present) proceeds to drop the dead bookkeeping. This makes the
        docstring invariant true by *enforcement* (the marker check), not by
        assertion. The done-marker path (:meth:`complete_recovery`) always writes
        the marker before invoking this cleanup, so an already-completed migration
        (marker present at open) still cleans up exactly as before — no regression.

        Then gated on the progress counter / in-progress marker being present, so
        the common path (empty-store flip / already-cleaned) does two metadata
        point-gets and no-ops, and the work runs at most once (both keys are
        deleted here).
        """
        if not self._has_local_migration_done_marker():
            # Interrupted (flipped-but-unfinished) migration: keep the resume
            # ledger + progress counter + in-progress marker for
            # :meth:`complete_recovery`.
            return
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        progress = metadata_cf.get(TTL_BACKFILL_PROGRESS_KEY, default=None)
        in_progress = metadata_cf.get(TTL_BACKFILL_IN_PROGRESS_KEY, default=None)
        if progress is None and in_progress is None:
            return
        self._drop_local_cf_if_exists(TTL_BACKFILL_STAMPED_CF_NAME)
        batch = WriteBatch(raw_mode=True)
        metadata_handle = self.get_column_family_handle(METADATA_CF_NAME)
        if progress is not None:
            batch.delete(TTL_BACKFILL_PROGRESS_KEY, metadata_handle)
        if in_progress is not None:
            # Backstop clear for a backfill that armed the marker and died before
            # its first chunk committed (so it never reached its own disarm) on a
            # store that has since been genuinely completed. This is the last
            # writer of the marker's lifecycle: with the done-marker present it
            # can never be needed again, and leaving it would keep
            # :meth:`has_incomplete_ttl_migration` reporting True forever.
            batch.delete(TTL_BACKFILL_IN_PROGRESS_KEY, metadata_handle)
        self._write(batch)

    def _complete_pending_backfill(
        self,
        expires_at_ms: int,
        chunk_size: int,
        total_pending: int,
    ) -> int:
        """
        Chunk-backfill the leftover legacy keys censused in
        ``__ttl_backfill_pending__``. Mirrors
        :meth:`backfill_legacy_records` but drives its census from the pending CF
        instead of the full default CF, and uses the pending-CF delete as its
        durable progress cursor (no integer cursor needed — a key leaves pending
        only once it has been stamped + indexed + produced atomically).

        Per chunk (up to ``chunk_size`` pending keys, byte-sorted):

        1. Point-get the key's current default-CF value; wrap it whole with
           ``encode_ttl_value(expires_at_ms, value)``, write the ``__ttl_index__``
           entry, and delete the key from the pending CF — all in one WriteBatch.
        2. Produce the chunk's stamped + header-bearing default-CF records to the
           changelog, then flush with a bounded timeout and raise
           :class:`ChangelogFlushError` if the chunk is not confirmed delivered —
           the local commit must never get ahead of the changelog.
        3. Commit the WriteBatch with the raw writer (no sweep — the leftovers
           expire in the future).

        The pending CF is scanned ONCE end-to-end via a seek-based continuation
        cursor: after each chunk the scan resumes from the chunk's
        last (now-deleted) key instead of re-reading from the head, so RocksDB
        never re-walks the accumulating tombstones (the old head-rescan was
        O(n^2) in the pending size).

        :param total_pending: leftover count already computed by the caller
            (:meth:`complete_recovery`), reused here as the DEBUG progress
            denominator so the pending CF is not rescanned.
        :return: count of leftover records stamped on this run.
        """
        self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        pending_cf = self.get_or_create_column_family(TTL_BACKFILL_PENDING_CF_NAME)
        default_cf = self.get_or_create_column_family("default")
        default_handle = self.get_column_family_handle("default")
        index_handle = self.get_column_family_handle(TTL_INDEX_CF_NAME)
        pending_handle = self.get_column_family_handle(TTL_BACKFILL_PENDING_CF_NAME)

        headers: Optional[HeadersMapping] = None
        if self._changelog_producer is not None:
            headers = {
                CHANGELOG_CF_MESSAGE_HEADER: "default",
                # Completion runs at recovery with no triggering live message, so
                # there are no processed offsets to encode. The live backfill
                # (:meth:`backfill_legacy_records`) also encodes ``None`` here so its
                # migration re-stamps are likewise always-apply on a later restore.
                CHANGELOG_PROCESSED_OFFSETS_MESSAGE_HEADER: json_dumps(None),
                # Completion records are stamped, so they carry the stamped bit; a
                # subsequent restore then sees an all-stamped changelog and never
                # re-enters completion.
                CHANGELOG_TTL_STAMPED_HEADER: b"\x01",
            }

        stamped_count = 0
        # ONE delivery-accounting phase for the whole completion operation,
        # constructed BEFORE the chunk loop: accounting is CUMULATIVE across the
        # chunks of a single operation, so each chunk's confirm sees
        # ``produced - acked`` over every chunk produced so far (a per-chunk
        # object would reset the count and stop detecting a stall carried over
        # from an earlier chunk).
        phase = MigrationDeliveryPhase()
        # Seek-based continuation cursor. ``seek_from`` is the last
        # key of the previous chunk; that chunk deleted it from the pending CF, so
        # an inclusive ``from_key`` seek lands on the next live key and the scan
        # never re-walks the tombstones the old head-rescan re-visited each chunk.
        # Crash-safety is unchanged: a fresh recovery call restarts the scan from
        # the head (``seek_from is None``) and redoes any keys whose chunk did not
        # commit — re-stamping a raw legacy value is idempotent (whole-value-once,
        # never an already-stamped one, since a stamped key has left pending).
        seek_from: Optional[bytes] = None
        while True:
            # CENSUS one chunk from the pending CF in byte-sorted order, resuming
            # from ``seek_from`` so each key is visited at most once per session.
            chunk_keys: list[bytes] = []
            if seek_from is None:
                chunk_iter = pending_cf.items()
            else:
                chunk_iter = pending_cf.items(from_key=seek_from)
            for raw_key, _ in chunk_iter:
                chunk_keys.append(cast(bytes, raw_key))
                if len(chunk_keys) >= chunk_size:
                    break
            if not chunk_keys:
                break
            seek_from = chunk_keys[-1]

            batch = WriteBatch(raw_mode=True)
            produce: list[tuple[bytes, bytes]] = []
            for key in chunk_keys:
                raw_value = default_cf.get(key, default=None)
                if raw_value is None:
                    # Censused key whose default-CF entry vanished (tombstoned
                    # since census). Nothing to stamp; just drop the stale
                    # pending entry so the cursor advances.
                    batch.delete(key, pending_handle)
                    continue
                stamped = encode_ttl_value(expires_at_ms, cast(bytes, raw_value))
                batch.put(key, stamped, default_handle)
                # Sentinel-stamped (never-expire) records skip the expiry index,
                # per the codec invariant (the all-expired fallback stamps
                # leftovers with SENTINEL_NEVER); every other expiry is indexed.
                if expires_at_ms != SENTINEL_NEVER:
                    batch.put(encode_index_key(expires_at_ms, key), b"", index_handle)
                batch.delete(key, pending_handle)
                produce.append((key, stamped))
                stamped_count += 1

            if self._changelog_producer is not None and produce:
                for key, stamped in produce:
                    # Migration route (non-transactional under exactly-once).
                    self._changelog_producer.produce(
                        key=key,
                        value=stamped,
                        headers=headers,
                        migration=True,
                        # Per-phase delivery accounting.
                        on_delivery=phase.on_delivery,
                    )
                    phase.record_produced()
                # Confirm the chunk is durably on the changelog BEFORE the local
                # commit; a stuck broker raises rather than writing local-ahead.
                self._flush_backfill_changelog(self._changelog_producer, phase)

            # COMMIT atomically: default puts + index puts + pending deletes. The
            # pending deletes are the durable cursor — a crash before this commit
            # leaves the chunk's keys in pending and the next pass redoes them.
            self._write(batch)

            # PROGRESS: one DEBUG line per chunk on the recovery-completion
            # path, distinct from the live backfill message so the source is
            # clear in logs. Denominator is the initial leftover census; the
            # caller still emits the final "completed … migration" log at INFO.
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "Recovery: legacy-TTL migration completion progress: "
                    "%d / %d leftover record(s) stamped path=%s",
                    stamped_count,
                    total_pending,
                    self._path,
                )

            del batch, produce

        return stamped_count

    def write(
        self,
        cache: PartitionTransactionCache,
        changelog_offset: Optional[int],
        batch: Optional[WriteBatch] = None,
    ):
        """
        Write data to RocksDB.

        For TTL-enabled partitions this also persists the high-water mark and
        runs the bounded sweep over the secondary expiry index, all within
        the same WriteBatch so the on-disk commit is atomic.

        For legacy / unflipped partitions (the 99% no-TTL workload) the path
        is byte-identical to v3.23.6: no stamp prefix, no high-water write,
        no sweep, no index CF use. The hot-path branch is a single Python
        attribute check.

        :param cache: The modified data
        :param changelog_offset: The changelog message offset of the data.
        :param batch: prefilled `rocksdict.WriteBatch`, optional.
        """
        prefilled = batch is not None
        if batch is None:
            batch = WriteBatch(raw_mode=True)

        column_families = cache.get_column_families()

        # Iterate over the transaction update cache and stage writes verbatim.
        # For unflipped partitions this commits the cache as-is — exactly the
        # v3.23.6 behavior. For flipped partitions the transaction layer has
        # already stamped values and emitted index-CF writes into the cache.
        # Keys re-written into the default CF in this same flush. The TTL sweep
        # reads committed disk state (not this uncommitted batch), so it must not
        # delete a key the batch just refreshed — otherwise the stale-read delete
        # clobbers the fresh write. Track TTL-index keys too: a refreshed value
        # can legitimately stage the same expiry index key the sweep is visiting.
        staged_default_keys: set[bytes] = set()
        staged_ttl_index_keys: set[bytes] = set()
        # Only track staged keys when a sweep will actually consume them. For
        # legacy / unflipped partitions (the 99% no-TTL workload) the sweep never
        # runs, so this keeps the inner write loop byte-identical to v3.23.6.
        track_staged = self.uses_ttl_stamps
        for cf_name in column_families:
            cf_handle = self.get_column_family_handle(cf_name)

            updates = cache.get_updates(cf_name=cf_name)
            for prefix_update_cache in updates.values():
                for key, value in prefix_update_cache.items():
                    batch.put(key, value, cf_handle)
                    if track_staged:
                        if cf_name == "default":
                            staged_default_keys.add(key)
                        elif cf_name == TTL_INDEX_CF_NAME:
                            staged_ttl_index_keys.add(key)

            deletes = cache.get_deletes(cf_name=cf_name)
            for key in deletes:
                batch.delete(key, cf_handle)

        if self.uses_ttl_stamps and not self._ttl_flag_persisted:
            # RE-ASSERT THE FLIP FLAG. A flipped partition must never commit a
            # stamped value without ``__ttl_enabled__`` being committed too:
            # every value in the default CF is stamped from here on, and a store
            # that reopens without the flag reads them in legacy mode and dies in
            # the value deserializer. The flush-time flip sets the
            # runtime flag at PREPARE while the flag bytes ride the transaction
            # cache, so an abort between the two (rebalance, changelog error,
            # failed checkpoint) leaves the object flipped with nothing on disk
            # and no later transaction re-staging the flag — this closes that
            # window at the last possible moment, inside the same atomic batch as
            # the values themselves. Idempotent and self-disabling: one bool test
            # per flush once the flag is known committed, and nothing at all on
            # the legacy path. A duplicate put of the identical bytes (the flip
            # flush stages them too) is harmless.
            metadata_handle = self.get_column_family_handle(METADATA_CF_NAME)
            batch.put(TTL_ENABLED_KEY, b"\x01", metadata_handle)
            batch.put(
                STATE_FORMAT_VERSION_KEY,
                int_to_bytes(STATE_FORMAT_VERSION),
                metadata_handle,
            )

        if self.uses_ttl_stamps and self._high_water_ms is not None:
            batch.put(
                TTL_HIGH_WATER_KEY,
                int_to_bytes(self._high_water_ms),
                self.get_column_family_handle(METADATA_CF_NAME),
            )

        sequence = None
        next_start = self._sweep_start
        if self._prepared_sweep and self._prepared_sweep[0]() is cache:
            next_start = self._prepared_sweep[1]
        if self.uses_ttl_stamps and not self._ttl_changelog_tombstones:
            # OFF path (escape hatch): local-only sweep, exactly the pre-change
            # behavior. On the ON path (default) eviction + index GC were already
            # staged into the transaction cache at prepare-time
            # (:meth:`sweep_expired_into_cache`) and are applied by the cache walk
            # above — main-CF evictions also produced as changelog tombstones —
            # so no sweep runs here. ``staged_*`` tracking above stays for this
            # OFF path.
            next_start = self._run_sweep(
                batch=batch,
                staged_default_keys=staged_default_keys,
                staged_ttl_index_keys=staged_ttl_index_keys,
            )

        # Save the latest changelog topic offset to know where to recover from
        # It may be None if changelog topics are disabled
        if changelog_offset is not None:
            self._update_changelog_offset(batch=batch, offset=changelog_offset)
        if self.uses_ttl_stamps and not prefilled:
            # Late writes and same-stamp refreshes can repopulate the range
            # cleared by this sweep. Include the earliest such key next time.
            if staged_ttl_index_keys:
                next_start = min(next_start, min(staged_ttl_index_keys))
            # A direct CF write between prepare and flush may have inserted
            # an earlier key. Never certify an old scan with a newer sequence.
            current_sequence = self._db.latest_sequence_number()
            if self._sweep_sequence != current_sequence:
                next_start = b""
            if next_start:
                # One sequence number per operation, including this final put.
                # Any later raw write (replay, rebuild, older library) invalidates
                # the hint on reopen without needing a second write or a delete.
                sequence = current_sequence + len(batch) + 1
                batch.put(
                    TTL_SWEEP_START_KEY,
                    int_to_bytes(sequence) + next_start,
                    self.get_column_family_handle(METADATA_CF_NAME),
                )

        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                'Flushing state changes to the disk path="%s" '
                "changelog_offset=%s bytes_total=%d",
                self.path,
                changelog_offset,
                batch.size_in_bytes(),
            )

        self._write(batch)
        if self.uses_ttl_stamps and not prefilled:
            self._sweep_start = next_start
            self._sweep_sequence = sequence
        if self.uses_ttl_stamps:
            # The batch committed, so any flip flag it carried — the one staged
            # by a flush-time flip, or the re-assert above — is now durable.
            # Memoised AFTER the write, never before: an exception from
            # ``_write`` must leave this False so the next flush re-asserts.
            self._ttl_flag_persisted = True

    # ------------------------------------------------------------------
    # TTL flip / probe helpers (used by the transaction at flush time).
    # ------------------------------------------------------------------

    def main_cf_has_user_data(self) -> bool:
        """
        Return True if the default column family already contains at least one
        entry. Used by the transaction layer at flush time to decide between
        the empty-store flip path and the populated-store auto-backfill path.

        ``seek_to_first`` on the default CF runs once per partition lifetime
        (only on the flush that flips), so its cost is irrelevant.
        """
        return self._main_cf_has_user_data()

    def flip_into_ttl_mode(self, batch: WriteBatch) -> None:
        """
        Atomically flip this partition into TTL mode.

        Called by the transaction layer from ``flush()`` when a TTL write is
        detected on a partition whose default CF is empty (the empty-store
        fast path). Writes ``__ttl_enabled__`` and ``__ttl_format_version__``
        to the metadata CF in the **same** ``batch`` as the first stamped
        user writes, so the change is atomic on disk and replayable through
        the changelog.

        After this call:

        - ``self.uses_ttl_stamps`` is True; the next transaction starts in
          TTL mode and stamps inline.
        - The ``__ttl_index__`` CF exists; subsequent writes can index
          non-sentinel entries.
        - The ``__ttl_format_version__`` marker is on disk; future opens
          take the TTL-aware branch in ``__init__``.
        """
        metadata_handle = self.get_column_family_handle(METADATA_CF_NAME)
        batch.put(TTL_ENABLED_KEY, b"\x01", metadata_handle)
        batch.put(
            STATE_FORMAT_VERSION_KEY,
            int_to_bytes(STATE_FORMAT_VERSION),
            metadata_handle,
        )
        # Lazily create the index CF on first need.
        self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        self.uses_ttl_stamps = True

    def backfill_legacy_records(
        self,
        expires_at_ms: int,
        changelog_producer: Optional[ChangelogProducer],
        processed_offsets: Optional[dict[str, int]],
        staged_default_keys: set[bytes],
        chunk_size: int,
        skip_already_stamped: bool = True,
    ) -> int:
        """
        Provably-complete backfill: census the full default-CF key list FIRST,
        then chunk over that
        frozen list, point-getting each value fresh and re-stamping it with a
        uniform ``expires_at_ms`` expiry.

        **Peak memory.** Peak transient memory is
        **O(census key count)** — the full sorted ``key_list`` is materialized up
        front (~80 B/key), which is exactly what ``_CENSUS_SPILL_WARN_THRESHOLD``
        guards. Only the *values* are chunk-bounded: each chunk point-gets and
        holds one ``chunk_size`` batch of values at a time, persisting and
        producing it before reading the next. (An earlier docstring incorrectly
        claimed peak memory ≈ one chunk; the key list dominates.)

        Called by the transaction layer from ``prepare()`` when a TTL write is
        detected on a partition whose default CF is **populated** *and*
        ``legacy_records_ttl`` is set (the backfill branch of
        ``_maybe_flip_or_reject``). The companion empty-store flip path
        (:meth:`flip_into_ttl_mode`) handles the empty-CF case.

        **Why census-then-chunk (no iterate-while-write).** The earlier design
        held a single live forward iterator over the default CF *while* writing
        re-stamped values back into that same CF. At real scale (200k+ keys,
        SST flushes/compactions triggered mid-iteration) that read-while-write
        pattern can skip or duplicate keys — and a single skipped key flips a
        populated store into TTL mode with an un-stamped value, which the read
        path then mis-strips → corruption (the live incident). Instead we freeze
        the set of keys to stamp up front via a single ``keys()`` scan and drive
        the write loop from that frozen Python list, point-getting each value
        with ``default_cf.get(key)``. The read driver is independent of the CF's
        live structure, so every census key is visited **exactly once**.

        **Stamped-key ledger resume (crash-safe against interleaved writes).**
        This **supersedes** the original integer-cursor-over-a-re-sorted-list
        resume, which double-wrapped/skipped keys when a legacy
        write landed between a crash and the resume (the sorted census shifted
        under a stale integer index). Instead, each chunk records the
        keys it stamped in the local-only ``__ttl_backfill_stamped__`` ledger CF,
        PUT in the **same WriteBatch** as the stamped values so ledger and data
        commit atomically. The census then excludes both ``staged_default_keys``
        and every ledger member. **Invariant:** on any (re-)run the census is
        exactly ``{keys on disk} − {staged} − {already stamped}``, which is
        insensitive to population changes across the crash gap — a fresh legacy
        key written during the gap is simply a not-yet-stamped census key and
        gets stamped; an already-stamped key is a ledger member and is excluded,
        so it is never re-read and never re-wrapped (no double-wrap). No integer
        index into a re-sorted list is ever consulted for resume.

        **In-progress marker (first-chunk crash window).** The ledger above only
        becomes non-empty once a chunk COMMITS LOCALLY, but this method is
        changelog-first (produce + flush-confirm, THEN commit). A crash inside the
        FIRST chunk's produce→commit window therefore leaves that chunk durable on
        the changelog with an empty ledger, an empty pending census (the leftovers
        were never produced, so they never replay and never get censused) and a
        still-legacy store — and the next warm restart replays the chunk, flips
        the store STORE-WIDE, and finds nothing to complete. To keep that window
        detectable, the durable local-only ``__ttl_backfill_in_progress__`` marker
        is armed in its OWN commit BEFORE the chunk loop and cleared after the
        last chunk commits. While it is set,
        :meth:`recover_from_changelog_message` ledgers every header-true
        default-CF record it replays, which rebuilds the resume cursor for that
        window; :meth:`has_incomplete_ttl_migration` and
        :meth:`complete_recovery` both consult it too.

        **Overwritten-key rule.** A ledger key that is *overwritten by a plain
        (non-``ttl=``) legacy write during the crash→resume gap* is left as that
        raw value (it stays a ledger member and is excluded from the resumed
        census); the fail-safe read then treats it as never-expires — which
        matches the semantics of the plain write that produced it. An overwrite
        via a ``ttl=`` write cannot happen out-of-band during the gap: the
        partition is still legacy, so such a write itself *resumes* the backfill
        rather than landing a stamped value. No stamp-time value inspection and
        no write-path ledger maintenance is therefore required.

        **Don't-double-stamp guard (``skip_already_stamped``, default True).**
        The census is *supposed* to hold only not-yet-stamped values, and on the
        happy path it does. It does not when an earlier decision left stamped
        values behind: a v3.24.0 census the cold-adopt path quarantined leaves a
        LEGACY store full of already-stamped values, and the first live ``ttl=``
        write hands all of them to this loop — wrapped a second time into
        ``8B||8B||json`` AND produced to the changelog, so the first read after
        the next restart dies in the value deserializer. Defense in depth: any
        value that
        :func:`_stamp_evidence_for` classifies ``"stamped"`` is NOT re-wrapped.
        It is left byte-identical, indexed at its OWN stamp so the sweep can
        still reclaim it, ledgered (it needs no stamping, now or on a resume) and
        NOT produced to the changelog — its bytes there are already correct. The
        skipped count is reported in the FINISHED log.

        Only the operator-instructed shapes can reach this loop with stamped
        values, so skipping them cannot mask a legitimate wrap; a legacy value
        whose first 8 bytes coincidentally decode in-window AND is followed by a
        payload that ALSO decodes in-window is the only false positive, and it is
        left never-expiring rather than corrupted.

        ``skip_already_stamped=False`` is passed by exactly one caller,
        :meth:`_resume_interrupted_live_backfill`: there the non-empty
        ``__ttl_backfill_stamped__`` ledger is definitive proof that THIS volume's
        own backfill produced the stamps, so the ledger complement is genuine
        legacy by construction — including the documented byte-coincidence
        residual (a legacy value whose prefix decodes), which must be wrapped
        once to keep the resumed cohort uniform.

        **No format inference otherwise.** Every other value read here is wrapped
        whole with ``encode_ttl_value(expires_at_ms, value)`` exactly once.
        ``_looks_like_stamped_value`` is **not** used anywhere in this path; it
        survives only for the recovery flag-discovery path.

        Per chunk (up to ``chunk_size`` keys from the frozen census list):

        1. Point-get each key's value fresh; wrap whole into a ``WriteBatch`` of
           default-CF puts + ``__ttl_index__`` puts
           (``encode_index_key(expires_at_ms, key)``) + a ``__ttl_backfill_stamped__``
           ledger put per key. Keys deleted since the census (``get`` → ``None``)
           are skipped and NOT ledgered. ``staged_default_keys`` were already
           excluded by the census.
        2. Produce the chunk's re-stamped default-CF records to the changelog
           (the index and ledger CFs are local-only and are never produced), then
           ``flush()`` the producer so its in-flight queue stays bounded.
        3. Stage the observability progress counter into the same batch and commit
           with the raw writer ``self._write(batch)`` — NOT ``self.write(...)`` —
           so no sweep runs (the partition is still legacy) and the per-chunk
           default + index + ledger puts commit atomically together.
        4. Drop the chunk's structures before reading the next.

        After the last chunk lands the caller writes ``__ttl_enabled__`` / the
        format version **last**, so the flip is durable only once every census
        key has been stamped (flag-last ordering). The ledger + progress
        counter are dead weight once flipped and are dropped on the next flipped
        open (:meth:`_cleanup_completed_backfill_bookkeeping`). The parallel
        empty-store flip path is :meth:`flip_into_ttl_mode`.

        :param expires_at_ms: uniform absolute event-time expiry to stamp on
            every pre-existing record (``high_water + legacy_records_ttl``).
        :param changelog_producer: the partition's changelog producer, or
            ``None`` when changelog topics are disabled (chunks still persist
            locally; production is skipped).
        :param processed_offsets: accepted for call-signature compatibility but
            deliberately NOT encoded into the changelog headers — migration
            re-stamps are always-apply records (see the header build below), so
            they carry no processed offsets, unlike the base ``_prepare`` path.
            Retained because callers still pass their triggering offset.
        :param staged_default_keys: serialized default-CF keys present in the
            current transaction's update cache (genuine in-batch user writes).
            They are skipped here and re-stamped with their own true pending
            stamp by ``_restamp_default_cf_cache_for_flip``.
        :param skip_already_stamped: leave values that are ALREADY TTL stamps
            byte-identical (index + ledger only, no re-wrap, no produce) instead
            of stamping them a second time. Default True; only the ledger-driven
            resume passes False (see above).
        :return: count of pre-existing records re-stamped on this run (already-
            stamped values, ledger members, staged, and deleted-since-census keys
            are not counted).
        """
        # Pre-create the index + stamped-ledger CFs so the per-chunk batch never
        # races a CF creation.
        self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        stamped_ledger = self.get_or_create_column_family(TTL_BACKFILL_STAMPED_CF_NAME)
        default_cf = self.get_or_create_column_family("default")
        default_handle = self.get_column_family_handle("default")
        index_handle = self.get_column_family_handle(TTL_INDEX_CF_NAME)
        metadata_handle = self.get_column_family_handle(METADATA_CF_NAME)
        stamped_handle = self.get_column_family_handle(TTL_BACKFILL_STAMPED_CF_NAME)

        headers: Optional[HeadersMapping] = None
        if changelog_producer is not None:
            headers = {
                CHANGELOG_CF_MESSAGE_HEADER: "default",
                # Migration re-stamps are ALWAYS-APPLY: encode NO processed offsets
                # (``json_dumps(None)``), matching ``_complete_pending_backfill`` and
                # ``_produce_migration_done_marker``. A re-stamp only adds the
                # deterministic 8-byte TTL prefix to an ALREADY-committed legacy value,
                # so its durability must not hinge on the triggering live write's
                # source offset. Encoding that offset (as ``_prepare`` does for genuine
                # live writes) let ``RecoveryPartition._should_apply_changelog`` SKIP
                # these records on a cold restore of an interrupted migration whose
                # triggering write was never committed; the skipped re-stamp then never
                # ran its ``__ttl_backfill_pending__`` supersession delete, so the
                # already-backfilled key was wrongly re-stamped by
                # ``complete_recovery`` (the recovery-offset-skip bug).
                CHANGELOG_PROCESSED_OFFSETS_MESSAGE_HEADER: json_dumps(None),
                # Backfill records are always stamped (re-stamped legacy values),
                # so they unconditionally carry the stamped bit. The base
                # ``_prepare`` cannot set it for these because they are produced
                # directly here, before ``uses_ttl_stamps`` is flipped to True.
                CHANGELOG_TTL_STAMPED_HEADER: b"\x01",
            }

        # Step 0 — CENSUS: materialize the not-yet-stamped key list ONCE, with no
        # concurrent writes to the default CF (backfill is sequential inside
        # prepare(); processing is paused). Keys only — values are point-got fresh
        # per chunk. ``sorted`` makes the order explicit and reproducible.
        # ``staged_default_keys`` are excluded (re-stamped only by the caller's
        # ``_restamp_default_cf_cache_for_flip``); ``__ttl_backfill_stamped__``
        # ledger members are excluded because a prior interrupted run already
        # stamped them — this is the crash-safe resume that makes the census
        # insensitive to interleaved legacy writes (see the docstring invariant).
        # The ledger membership test is a point-get on the (separate) ledger CF,
        # never on the default CF, and never inspects value content.
        #
        # On the common FIRST-flip path the ledger is empty,
        # so the per-key ``not in stamped_ledger`` point-get would always be a
        # (bloom) negative. Probe the ledger ONCE up front and drop the per-key
        # membership term entirely when it is empty — only a resume over a
        # non-empty ledger pays the per-key check.
        if self._live_backfill_ledger_has_any():
            key_list: list[bytes] = sorted(
                cast(bytes, key)
                for key in default_cf.keys()
                if cast(bytes, key) not in staged_default_keys
                and cast(bytes, key) not in stamped_ledger
            )
        else:
            key_list = sorted(
                cast(bytes, key)
                for key in default_cf.keys()
                if cast(bytes, key) not in staged_default_keys
            )
        total = len(key_list)
        if total > _CENSUS_SPILL_WARN_THRESHOLD:
            logger.warning(
                "TTL legacy backfill censused %d keys at path=%s; the key list "
                "is held in memory (~80 B/key). For multi-million-key stores a "
                "spill-to-disk census will be needed; proceeding "
                "in memory for now.",
                total,
                self._path,
            )

        # STARTED bracket (lifecycle log). One INFO line once the census count
        # is known, before the chunk loop, so an operator sees the migration
        # bracket open even when the app's periodic status logger is off in
        # production. The matching FINISHED line is emitted after the last
        # chunk commits; the per-chunk progress line sits between them and the
        # caller's "Backfilled N … flipped" log confirms the flip.
        logger.info(
            "TTL legacy backfill STARTED: %d records to re-stamp path=%s",
            total,
            self._path,
        )

        # Cumulative count of records stamped by any prior interrupted run, used
        # only to keep ``__ttl_backfill_progress__`` a monotonic observability
        # counter across resumes. Resume CORRECTNESS rides the stamped-ledger
        # census exclusion above, NOT this integer (relying on the integer was
        # the original resume bug).
        prior_stamped = self._load_backfill_progress()

        # ONE delivery-accounting phase for the whole backfill operation,
        # constructed BEFORE the chunk loop: accounting is CUMULATIVE across the
        # chunks of a single operation, so each chunk's confirm sees
        # ``produced - acked`` over every chunk produced so far (a per-chunk
        # object would reset the count and stop detecting a stall carried over
        # from an earlier chunk).
        phase = MigrationDeliveryPhase()

        # ARM the durable in-progress marker in its OWN commit, BEFORE the first
        # chunk is produced, so it is on disk ahead of anything this backfill puts
        # on the changelog. This is the only artifact that survives a crash inside
        # the first chunk's produce→commit window (see the docstring). Skipped for
        # an empty census: there is no chunk to crash in, and the unconditional
        # clear below still covers a marker left by an earlier interrupted run.
        # Idempotent — a resume re-arms an already-armed marker as a no-op put.
        if total:
            self._set_backfill_in_progress(True)

        restamped = 0
        preserved = 0
        run_pos = 0
        # The plausibility clock for the don't-double-stamp guard, read ONCE per
        # backfill: the backfill is a single bounded operation, so a per-key
        # wallclock read would only add syscalls without changing any verdict.
        now_ms = self._now_ms()
        while run_pos < total:
            chunk_keys = key_list[run_pos : run_pos + chunk_size]

            # RE-STAMP this chunk: point-get each value fresh and wrap whole.
            batch = WriteBatch(raw_mode=True)
            produce: list[tuple[bytes, bytes]] = []
            for key in chunk_keys:
                raw_value = default_cf.get(key, default=None)
                if raw_value is None:
                    # Deleted since the census — nothing to stamp, no index
                    # entry to create, not ledgered. Skip cleanly.
                    continue
                own_stamp: Optional[int] = None
                if skip_already_stamped:
                    own_stamp = _own_stamp_if_stamped(cast(bytes, raw_value), now_ms)
                if own_stamp is not None:
                    # ALREADY a TTL stamp: keep it byte-identical (no re-wrap, no
                    # produce -- the changelog copy is already right) and index it
                    # at its OWN expiry so the sweep can reclaim it. Ledgered so a
                    # resume never revisits it. See the docstring's
                    # don't-double-stamp guard for the production incident.
                    if own_stamp != SENTINEL_NEVER:
                        batch.put(encode_index_key(own_stamp, key), b"", index_handle)
                    batch.put(key, b"", stamped_handle)
                    preserved += 1
                    continue
                stamped = encode_ttl_value(expires_at_ms, cast(bytes, raw_value))
                batch.put(key, stamped, default_handle)
                # A SENTINEL_NEVER (never-expires) expiry must
                # NOT be indexed — a sentinel-stamped record never expires, so a
                # ``__ttl_index__`` entry for it is a permanent, never-swept leak
                # (parity with ``_complete_pending_backfill`` / ``_adopt_v3240_stamps``
                # / ``_restamp_default_cf_cache_for_flip``). Reachable here via the
                # resume / ``_resume_interrupted_live_backfill`` fallback and via the
                # additive-sum clamp (``clamp_additive_expiry``).
                if expires_at_ms != SENTINEL_NEVER:
                    batch.put(encode_index_key(expires_at_ms, key), b"", index_handle)
                # LEDGER this key as stamped IN THE SAME batch, so a crash cannot
                # leave a key stamped-on-disk but absent from the resume ledger
                # (which would double-wrap it on the next run).
                batch.put(key, b"", stamped_handle)
                produce.append((key, stamped))
                restamped += 1

            # PRODUCE this chunk's re-stamped default-CF records, then flush with
            # a bounded timeout and confirm delivery BEFORE the local commit: a
            # stuck broker raises rather than letting the local store get ahead of
            # the changelog. This also keeps the in-flight queue
            # bounded across chunks.
            if changelog_producer is not None and produce:
                for key, stamped in produce:
                    # Route via the non-transactional migration producer
                    # under exactly-once so the per-chunk flush below is durable
                    # before the local write.
                    changelog_producer.produce(
                        key=key,
                        value=stamped,
                        headers=headers,
                        migration=True,
                        # Per-phase delivery accounting.
                        on_delivery=phase.on_delivery,
                    )
                    phase.record_produced()
                self._flush_backfill_changelog(changelog_producer, phase)

            # ADVANCE the observability counter IN THE SAME batch as the chunk's
            # puts. It is cumulative (prior runs + this run) so it never regresses
            # across a resume; it is NOT read back for resume decisions.
            run_pos += len(chunk_keys)
            batch.put(
                TTL_BACKFILL_PROGRESS_KEY,
                int_to_bytes(prior_stamped + restamped),
                metadata_handle,
            )

            # COMMIT this chunk atomically (default + index + ledger puts +
            # progress counter).
            self._write(batch)

            # PROGRESS: one DEBUG line per chunk (~chunk_size records, default
            # 10k) so a large/long backfill is observable instead of looking
            # like a hang. ``run_pos`` is this run's census position; the final
            # completion log is still emitted by the caller.
            logger.debug(
                "TTL legacy backfill progress: %d / %d records re-stamped path=%s",
                run_pos,
                total,
                self._path,
            )

            # RELEASE: drop the chunk's structures before the next iteration.
            del batch, produce

        # DISARM: every census key is now stamped BOTH locally and on the
        # changelog, so the crash window the marker guards is closed. Cleared here
        # rather than after the caller's flag-last flip because the flip's own
        # crash window is already covered by the (now fully populated) ledger: a
        # replay-driven flip re-enters this method and censuses the empty
        # complement. Leaving it armed would make every later restart of a
        # migrated store re-report an incomplete migration.
        self._set_backfill_in_progress(False)

        # FINISHED bracket (lifecycle log). Closes the STARTED line above after
        # the last chunk has committed and before returning to the caller. The
        # caller's "Backfilled N … flipped (legacy_records_ttl)" log is the
        # separate flip confirmation; this line brackets the backfill loop.
        logger.info(
            "TTL legacy backfill FINISHED: %d records re-stamped, %d already "
            "stamped and left byte-identical path=%s",
            restamped,
            preserved,
            self._path,
        )
        if preserved:
            # LOUD: a legacy store should not be holding stamped values at all.
            # It means an earlier decision (a quarantined v3.24.0 census, a
            # rollback, a partial census) left them there, and re-wrapping them is
            # the double-stamp corruption -- so an operator must see
            # that this store was NOT the clean legacy store the backfill assumed.
            logger.warning(
                "TTL legacy backfill at path=%s left %d of %d censused record(s) "
                "UNCHANGED because they are already TTL-stamped (v3.24.0 values, "
                "or a store whose cold adoption was refused/rolled back). They "
                "were indexed at their own expiry instead of being wrapped a "
                "second time, which would have produced 8B||8B||payload and "
                "broken every read of them. Their changelog "
                "records are already correct and were not re-produced.",
                self._path,
                preserved,
                total,
            )

        return restamped

    def _load_backfill_progress(self) -> int:
        """
        Read the persisted backfill progress counter ``__ttl_backfill_progress__``
        from the metadata CF. Absent / undecodable = ``0`` (first run / no
        progress yet, or a stale/garbled value from an older build — handled
        gracefully by restarting the count at 0).

        This is now an **observability counter only** (cumulative
        records stamped so far); resume correctness rides the
        ``__ttl_backfill_stamped__`` ledger census exclusion, not this integer
        (see :meth:`backfill_legacy_records`). A stale integer left by the old
        integer-cursor build is therefore harmless: it can only make the
        counter's starting value wrong, never skip or re-stamp a key.
        """
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        raw = metadata_cf.get(TTL_BACKFILL_PROGRESS_KEY, default=None)
        if raw is None:
            return 0
        try:
            return int_from_bytes(cast(bytes, raw))
        except Exception:
            logger.warning(
                "Failed to decode TTL backfill progress cursor at %s; "
                "restarting the backfill from the beginning.",
                self._path,
            )
            return 0

    def _write(self, batch: WriteBatch):
        """
        Write `WriteBatch` to RocksDB
        :param batch: an instance of `rocksdict.WriteBatch`
        """
        # Raw batches (including replay and rebuilds) may insert anywhere.
        # Only write() knows enough to restore a tighter bound after commit.
        self._sweep_start = b""
        self._sweep_sequence = None
        self._prepared_sweep = None
        self._db.write(batch)

    def get(
        self, key: bytes, cf_name: str = "default"
    ) -> Union[bytes, Literal[Marker.UNDEFINED]]:
        """
        Get a key from RocksDB.

        :param key: a key encoded to `bytes`
        :param cf_name: rocksdb column family name. Default - "default"
        :return: a value if the key is present in the DB. Otherwise, `default`
        """
        result = self.get_or_create_column_family(cf_name).get(
            key, default=Marker.UNDEFINED
        )

        # RDict accept Any type as value but we only write bytes so we should only get bytes back.
        return cast(Union[bytes, Literal[Marker.UNDEFINED]], result)

    def iter_items(
        self,
        lower_bound: bytes,  # inclusive
        upper_bound: Optional[bytes] = None,  # exclusive
        backwards: bool = False,
        cf_name: str = "default",
    ) -> Iterator[tuple[bytes, bytes]]:
        """
        Iterate over key-value pairs within a specified range in a column family.

        :param lower_bound: The lower bound key (inclusive) for the iteration range.
        :param upper_bound: The upper bound key (exclusive) for the iteration range.
            `None` means the range is unbounded above.
        :param backwards: If `True`, iterate in reverse order (descending).
            Default is `False` (ascending).
        :param cf_name: The name of the column family to iterate over.
            Default is "default".
        :return: An iterator yielding (key, value) tuples.
        :raises ValueError: if `backwards=True` is combined with no upper bound,
            leaving no key to seek from.
        """
        if backwards:
            if upper_bound is None:
                raise ValueError(
                    "Backwards iteration requires an upper bound to seek from"
                )
            from_key = upper_bound
        else:
            from_key = lower_bound

        cf = self.get_or_create_column_family(cf_name=cf_name)

        # Set iterator bounds to reduce IO by limiting the range of keys fetched.
        # rocksdict yields zero rows when `ReadOptions` carries a lower bound and
        # no upper bound, so the two are set together or not at all.
        read_opt = ReadOptions()
        if upper_bound is not None:
            read_opt.set_iterate_lower_bound(lower_bound)
            read_opt.set_iterate_upper_bound(upper_bound)

        # RDict accepts Any type as value but we only write bytes so we should only get bytes back.
        items = cast(
            Iterator[tuple[bytes, bytes]],
            cf.items(from_key=from_key, read_opt=read_opt, backwards=backwards),
        )

        if not backwards:
            # NOTE: Forward iteration respects bounds correctly.
            # Also, we need to use yield from notation to replace RdictItems
            # with Python-native generator or else garbage collection
            # will make the result unpredictable.
            yield from items
        else:
            # NOTE: When iterating backwards, the `read_opt` lower bound
            # is not respected by Rdict for some reason. We need to manually
            # filter it here.
            for key, value in items:
                if key < lower_bound:
                    # Exit early if the key falls below the lower bound
                    break
                yield key, value

    def begin(self) -> RocksDBPartitionTransaction:
        return RocksDBPartitionTransaction(
            partition=self,
            dumps=self._dumps,
            loads=self._loads,
            changelog_producer=self._changelog_producer,
        )

    def exists(self, key: bytes, cf_name: str = "default") -> bool:
        """
        Check if a key is present in the DB.

        :param key: a key encoded to `bytes`.
        :param cf_name: rocksdb column family name. Default - "default"
        :return: `True` if the key is present, `False` otherwise.
        """
        cf_dict = self.get_or_create_column_family(cf_name)
        return key in cf_dict

    def get_changelog_offset(self) -> Optional[int]:
        """
        Get offset that the changelog is up-to-date with.
        :return: offset or `None` if there's no processed offset yet
        """
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        offset_bytes = metadata_cf.get(CHANGELOG_OFFSET_KEY)
        if offset_bytes is None:
            return None

        return int_from_bytes(offset_bytes)

    def write_changelog_offset(self, offset: int):
        """
        Write a new changelog offset to the db.

        To be used when we simply need to update the changelog offset without touching
        the actual data.

        :param offset: new changelog offset
        """
        batch = WriteBatch(raw_mode=True)
        self._update_changelog_offset(batch=batch, offset=offset)
        self._write(batch)

    def close(self):
        """
        Close the underlying RocksDB
        """
        start = time.monotonic()
        logger.debug(f'Closing rocksdb partition on "{self._path}"')
        # Clean the column family caches to drop references
        # Otherwise the Rocksdb won't close properly
        self._cf_handle_cache = {}
        self._cf_cache = {}
        # Stop background flush/compaction before closing so that db.close()
        # does not block waiting for it to wind down. On large DBs this wait
        # dominates the revoke sequence and is what pushes it past
        # max.poll.interval.ms during a rebalance handover; cancelling it
        # releases the OS lock in ~milliseconds. Unflushed memtable data is
        # preserved by the WAL, and cancelled compaction debt simply resumes
        # under the next owner.
        # Guarded with getattr because cancel_all_background is not present in
        # every rocksdict release within our supported range; when it's absent
        # we simply fall back to the plain (slower) close.
        cancel_all_background = getattr(self._db, "cancel_all_background", None)
        cancelled_background = False
        try:
            if cancel_all_background is not None:
                try:
                    cancel_all_background(True)
                    cancelled_background = True
                except Exception as exc:
                    # Never let a cancel failure skip the close() below - that
                    # would leak the OS lock (the exact livelock this PR fixes).
                    logger.warning(
                        f"Failed to cancel background work before closing rocksdb "
                        f'partition on "{self._path}"; attempting close anyway. '
                        f"({exc})"
                    )
            self._db.close()
        except Exception as exc:
            # "Shutdown in progress" is only expected *after* a successful
            # cancel_all_background(); there the DB still closes and the lock is
            # released, so it is benign. On the plain-close fallback (never
            # cancelled) or for any other text it is a real failure and
            # propagates.
            if cancelled_background and "shutdown in progress" in str(exc).lower():
                logger.debug(
                    f'Benign "shutdown in progress" closing rocksdb partition on '
                    f'"{self._path}" after cancelling background work; lock '
                    f"released. ({exc})"
                )
            else:
                raise
        elapsed = round(time.monotonic() - start, 4)
        logger.debug(f'Closed rocksdb partition on "{self._path}" in {elapsed}s')

    @property
    def path(self) -> str:
        """
        Absolute path to RocksDB database folder
        :return: file path
        """
        return self._path

    @classmethod
    def destroy(cls, path: str):
        """
        Delete underlying RocksDB database

        The database must be closed first.

        :param path: an absolute path to the RocksDB folder
        """
        Rdict.destroy(path=path)

    def get_column_family_handle(self, cf_name: str) -> ColumnFamily:
        """
        Get a column family handle to pass to it WriteBatch.
        This method will cache the CF handle instance to avoid creating them
        repeatedly.

        :param cf_name: column family name
        :return: instance of `rocksdict.ColumnFamily`
        """
        if (cf_handle := self._cf_handle_cache.get(cf_name)) is None:
            self.get_or_create_column_family(cf_name)
            cf_handle = self._db.get_column_family_handle(cf_name)
            self._cf_handle_cache[cf_name] = cf_handle
        return cf_handle

    def get_or_create_column_family(self, cf_name: str) -> Rdict:
        """
        Get a column family instance.
        This method will cache the CF instance to avoid creating them repeatedly.

        :param cf_name: column family name
        :return: instance of `rocksdict.Rdict` for the given column family
        """
        if (cf := self._cf_cache.get(cf_name)) is None:
            try:
                cf = self._db.get_column_family(cf_name)
            except Exception as exc:
                if "does not exist" not in str(exc):
                    raise
                cf = self._db.create_column_family(
                    cf_name, options=self._rocksdb_options
                )
            self._cf_cache[cf_name] = cf
        return cf

    def list_column_families(self) -> List[str]:
        return self._db.list_cf(self._path)

    # ------------------------------------------------------------------
    # TTL machinery (only used when ``uses_ttl_stamps`` is True).
    # ------------------------------------------------------------------

    def set_sweep_time_limit(
        self, seconds: Optional[float], force: bool = False
    ) -> None:
        """
        Set the time limit in seconds for the next TTL sweep. It is the share
        of the checkpoint's time budget for this partition. An explicit
        ``max_sweep_duration`` option takes priority over it, unless ``force``
        is set (the checkpoint does that on a revoke).
        """
        self._sweep_time_limit = seconds
        self._sweep_time_limit_forced = force

    def _sweep_deadline(self, started_at: float) -> tuple[Optional[float], str]:
        """
        The ``time.monotonic()`` value at which a TTL sweep that started at
        ``started_at`` must stop (``None`` for no time limit), and the name of
        the limit for the sweep log.
        """
        if self._max_sweep_duration is not None and not self._sweep_time_limit_forced:
            return started_at + self._max_sweep_duration, "max_sweep_duration"
        if self._sweep_time_limit is not None:
            return started_at + self._sweep_time_limit, "checkpoint_time_budget"
        return None, ""

    @staticmethod
    def _sweep_deadline_passed(deadline: Optional[float], visited: int) -> bool:
        """
        ``True`` when the sweep used its time budget. The first index entry is
        exempt: a sweep that never makes progress would stop expiry on a disk
        slow enough to use the whole budget on one read.
        """
        return deadline is not None and visited > 0 and time.monotonic() >= deadline

    def _log_sweep(
        self,
        action: str,
        evicted: int,
        visited: int,
        started_at: float,
        stopped_by: str,
        now_ms: int,
    ) -> None:
        """
        Log the result of one TTL sweep. A sweep that is slow, or that the time
        budget stopped, is logged at INFO level; the usual fast sweep at DEBUG.
        """
        duration = time.monotonic() - started_at
        out_of_time = stopped_by not in ("none", "max_evictions_per_flush")
        notable = out_of_time or duration >= _SLOW_SWEEP_THRESHOLD
        if not (evicted or notable):
            return
        logger.log(
            logging.INFO if notable else logging.DEBUG,
            "TTL sweep %s %d expired entries on partition path=%s "
            "now_ms=%d budget=%d visited=%d duration=%.2fs stopped_by=%s",
            action,
            evicted,
            self._path,
            now_ms,
            self._max_evictions_per_flush,
            visited,
            duration,
            stopped_by,
        )

    def _sweep_index_keys(
        self, index_cf: Rdict, read_opt: ReadOptions
    ) -> Iterator[bytes]:
        # Direct column-family writes bypass _write(). If the database has
        # changed since the last checkpoint, scan from the beginning.
        sequence = self._db.latest_sequence_number()
        if sequence != self._sweep_sequence:
            self._sweep_start = b""
            self._prepared_sweep = None
        self._sweep_sequence = sequence

        # Rdict.items() hides iterator errors as normal exhaustion. Only
        # advance to the cutoff after a successful seek and complete scan.
        iterator = index_cf.iter(read_opt)
        iterator.seek(self._sweep_start)
        while iterator.valid():
            yield iterator.key()
            iterator.next()
        iterator.status()

    def _run_sweep(
        self,
        batch: WriteBatch,
        staged_default_keys: "set[bytes] | None" = None,
        staged_ttl_index_keys: "set[bytes] | None" = None,
    ) -> bytes:
        """
        Bounded-budget sweep over the secondary expiry index.

        Called from :meth:`write` so any deletes go into the same batch as
        the user-driven writes for atomicity.

        ``staged_default_keys`` are the default-CF keys re-written in this same
        flush. The sweep reads committed disk state, which is stale for those
        keys, so it must never delete them here.

        ``staged_ttl_index_keys`` are the TTL-index entries written in this
        batch. If a fresh write reuses the same expiry stamp as the stale index
        entry being swept, deleting that index key would orphan the fresh value.
        """
        staged_default: "set[bytes] | frozenset[bytes]" = (
            staged_default_keys or frozenset()
        )
        staged_ttl_index: "set[bytes] | frozenset[bytes]" = (
            staged_ttl_index_keys or frozenset()
        )
        if self._high_water_ms is None:
            # Cold start: no event-time established yet — skip the sweep.
            return self._sweep_start
        if self._adopt_provisional:
            # Provisional-adoption sweep guard: while a COLD-heuristic adoption
            # is provisional (uncorroborated), the sweep is a complete no-op so
            # no misidentified (or past-dated) adopted original is ever deleted
            # before an operator can roll back. Lifted on corroboration.
            return self._sweep_start

        budget = self._max_evictions_per_flush
        if budget <= 0:
            return self._sweep_start

        now_ms = self._high_water_ms
        index_cf = self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        main_cf = self.get_or_create_column_family("default")
        index_handle = self.get_column_family_handle(TTL_INDEX_CF_NAME)
        main_handle = self.get_column_family_handle("default")

        def delete_index_if_not_staged(index_key: bytes) -> None:
            if index_key not in staged_ttl_index:
                batch.delete(index_key, index_handle)

        # Bound the iterator at the cutoff stamp to skip future expiries
        # without paying for the iterator step. Build the cutoff prefix as
        # 8 BE bytes equal to ``now_ms + 1`` so any entry whose first
        # 8 bytes equal exactly ``now_ms`` is still iterated.
        upper_bound = int_to_bytes(now_ms + 1) if now_ms < (2**64 - 1) else None
        read_opt = ReadOptions()
        if upper_bound is not None:
            read_opt.set_iterate_upper_bound(upper_bound)

        evicted = 0
        visited = 0
        stopped_by = "none"
        started_at = time.monotonic()
        deadline, time_limit_name = self._sweep_deadline(started_at)
        # The budget counts every index-entry VISIT (ghost or genuine), not
        # just evictions, so a store dense with refresh-minted ghost index entries
        # cannot pay more than ``budget`` main-CF point-gets per sweep. Convergent:
        # ghosts shrink each sweep until none remain and cease consuming budget.
        for index_key in self._sweep_index_keys(index_cf, read_opt):
            # A budget or deadline break leaves this key unprocessed.
            next_start = index_key
            if visited >= budget:
                stopped_by = "max_evictions_per_flush"
                break
            if self._sweep_deadline_passed(deadline, visited):
                stopped_by = time_limit_name
                break

            try:
                idx_expires_at, user_key = decode_index_key(index_key)
            except ValueError:
                delete_index_if_not_staged(index_key)
                visited += 1
                continue

            if idx_expires_at > now_ms:
                # Sorted by expiry — the rest is in the future (no point-get, so
                # it is not counted against the visit budget).
                break
            visited += 1

            main_value = main_cf.get(user_key, default=None)
            if main_value is None:
                # Ghost: user deleted the main entry but the index still
                # points at it. GC the orphaned index entry.
                delete_index_if_not_staged(index_key)
                continue

            # Decode through the SAME strict validator as the live read path
            # ``decode_ttl_value`` accepts any 8-byte prefix as a
            # stamp, including ``0`` and implausibly-large values — but the read
            # path (``_safe_decode_stamp``) treats those as never-expires and
            # returns the value raw. Using it here closes the ``stamp==0``
            # divergence where a reader sees never-expires while the sweep would
            # decode ``0 <= now`` and silently evict the value.
            decoded_main = _safe_decode_stamp(cast(bytes, main_value))
            if decoded_main is None:
                # Not a plausible stamp (too short, raw legacy value, zero, or
                # out-of-range): the read path returns it raw as never-expires, so
                # the sweep must NOT delete it. Drop only the orphan index pointer.
                delete_index_if_not_staged(index_key)
                continue
            main_expires_at, _ = decoded_main
            # DOUBLE-STAMPED values are judged on their
            # ON-DISK outer stamp here, deliberately, even though the read path
            # unwraps them and honours the inner one. The index entry an earlier
            # build wrote for such a record carries that same outer stamp, so the
            # equality check below still matches and the record is reclaimed
            # instead of being stranded as an unsweepable ghost -- and reclaiming
            # it is the right outcome, since its real (inner) expiry is by
            # construction no LATER than the outer stamp the wrapping backfill
            # added on top of it. The on-disk repair belongs to the paths that can
            # rewrite the value atomically: changelog replay
            # (:meth:`_normalize_replay_value`) and the index rebuilds.

            if main_expires_at == SENTINEL_NEVER:
                # Ghost: key was overwritten by a plain ``state.set`` and
                # is now permanent. Drop the stale index pointer only.
                delete_index_if_not_staged(index_key)
                continue

            if main_expires_at == idx_expires_at and user_key not in staged_default:
                batch.delete(user_key, main_handle)
                delete_index_if_not_staged(index_key)
                evicted += 1
            else:
                # Ghost: key was overwritten with a fresh expiry stamp — either
                # already committed, or re-written in this same batch (in which
                # case the committed read above is stale). Drop only the stale
                # index pointer; deleting the key would clobber the fresh write.
                delete_index_if_not_staged(index_key)
        else:
            next_start = upper_bound or self._sweep_start

        self._log_sweep("evicted", evicted, visited, started_at, stopped_by, now_ms)
        return next_start

    def sweep_expired_into_cache(
        self,
        cache: PartitionTransactionCache,
        staged_default_keys: set[bytes],
        staged_ttl_index_keys: set[bytes],
    ) -> None:
        """
        Prepare-time sweep (the changelog-tombstone ON path).

        Identical eviction logic to :meth:`_run_sweep`, but stages its deletes
        into the transaction ``cache`` instead of a ``WriteBatch``, and takes the
        ``staged_*`` guard sets from the caller (derived from the same cache) so
        the #1129 same-flush protections are preserved byte-for-byte:

        - a main-CF eviction → ``cache.delete(user_key, cf_name="default")``,
          which the base ``_prepare`` turns into a changelog tombstone
          (``value=None`` + ``__ttl_stamped__`` header) AND ``write()`` applies as
          a local delete — the exact route a user ``state.delete()`` takes, so the
          changelog physically shrinks under compaction in step with the store;
        - index-CF GC → ``cache.delete(index_key, cf_name=TTL_INDEX_CF_NAME)``,
          which is LOCAL-ONLY (``__ttl_index__`` ∈ ``LOCAL_ONLY_CFS``, so
          ``_prepare`` skips it) and applied only by ``write()``.

        Runs in ``prepare()`` AFTER ``_maybe_flip_or_reject`` (so the runtime flip
        + freshly-stamped cache writes are visible) and BEFORE ``super().prepare()``
        (so tombstones ride the same changelog batch as the user writes). It reads
        committed disk state (``main_cf.get`` / disk index iterator) exactly as the
        write-time sweep did — this tx has committed nothing yet — so the eviction
        decisions are byte-identical; only the delete sink changes.

        ``prefix=b""`` is passed for every ``cache.delete``: the cache stores
        deletes in a flat, prefix-independent set and only uses ``prefix`` to pop a
        pending update — but the guards below guarantee a staged key is never
        evicted, so that pop is always a no-op.
        """
        if self._high_water_ms is None:
            # Cold start: no event-time established yet — skip the sweep.
            return
        if self._adopt_provisional:
            # Provisional-adoption sweep guard (ON path): no eviction while a
            # COLD-heuristic adoption is provisional (uncorroborated). Lifted
            # on corroboration.
            return

        budget = self._max_evictions_per_flush
        if budget <= 0:
            return

        now_ms = self._high_water_ms
        index_cf = self.get_or_create_column_family(TTL_INDEX_CF_NAME)
        main_cf = self.get_or_create_column_family("default")

        def delete_index_if_not_staged(index_key: bytes) -> None:
            if index_key not in staged_ttl_index_keys:
                cache.delete(index_key, prefix=b"", cf_name=TTL_INDEX_CF_NAME)

        upper_bound = int_to_bytes(now_ms + 1) if now_ms < (2**64 - 1) else None
        read_opt = ReadOptions()
        if upper_bound is not None:
            read_opt.set_iterate_upper_bound(upper_bound)

        evicted = 0
        visited = 0
        stopped_by = "none"
        started_at = time.monotonic()
        deadline, time_limit_name = self._sweep_deadline(started_at)
        # Budget counts every index-entry visit (ghost or genuine), bounding
        # main-CF point-gets to <= budget per sweep (parity with _run_sweep).
        for index_key in self._sweep_index_keys(index_cf, read_opt):
            # A budget or deadline break leaves this key unprocessed.
            next_start = index_key
            if visited >= budget:
                stopped_by = "max_evictions_per_flush"
                break
            if self._sweep_deadline_passed(deadline, visited):
                stopped_by = time_limit_name
                break

            try:
                idx_expires_at, user_key = decode_index_key(index_key)
            except ValueError:
                delete_index_if_not_staged(index_key)
                visited += 1
                continue

            if idx_expires_at > now_ms:
                # Sorted by expiry — the rest is in the future (no point-get, so
                # it is not counted against the visit budget).
                break
            visited += 1

            main_value = main_cf.get(user_key, default=None)
            if main_value is None:
                # Ghost: main entry gone but index still points at it.
                delete_index_if_not_staged(index_key)
                continue

            decoded_main = _safe_decode_stamp(cast(bytes, main_value))
            if decoded_main is None:
                # Not a plausible stamp: read path treats it as never-expires, so
                # never evict — drop only the orphan index pointer.
                delete_index_if_not_staged(index_key)
                continue
            main_expires_at, _ = decoded_main

            if main_expires_at == SENTINEL_NEVER:
                # Ghost: overwritten by a plain set → permanent. Drop the pointer.
                delete_index_if_not_staged(index_key)
                continue

            if (
                main_expires_at == idx_expires_at
                and user_key not in staged_default_keys
            ):
                # Genuine eviction: tombstone the main key (changelog + local) and
                # GC its index entry.
                cache.delete(user_key, prefix=b"", cf_name="default")
                delete_index_if_not_staged(index_key)
                evicted += 1
            else:
                # Ghost: overwritten with a fresh stamp (already committed or
                # re-written this flush). Drop only the stale index pointer;
                # deleting the key would clobber the fresh write.
                delete_index_if_not_staged(index_key)
        else:
            next_start = upper_bound or self._sweep_start

        self._log_sweep("tombstoned", evicted, visited, started_at, stopped_by, now_ms)
        self._prepared_sweep = (weakref.ref(cache), next_start)

    def _enforce_format_version(self) -> None:
        """
        Validate — and, for a v3.24.0 preview, UPGRADE IN PLACE — the on-disk
        format-version marker on a partition that is already flipped into TTL mode
        (``__ttl_enabled__`` was True at open time, or a warm signal flipped it).

        The shipping build carries the SAME
        :data:`STATE_FORMAT_VERSION` (=2) and stamp codec as the v3.24.0 preview,
        so a preview warm restart is forward-COMPATIBLE. Rather than reject a store
        whose marker is missing or below the current version (the old
        operator dead-end: "delete the state directory"), treat it as a preview to
        upgrade in place: rewrite the marker to :data:`STATE_FORMAT_VERSION` and log
        an INFO. This is what makes the warm upgrade "just work" for an earlier
        preview build that persisted the enabled flag with an older / absent marker.

        A marker already ``>= STATE_FORMAT_VERSION`` is accepted unchanged (the
        common case). Stores that never enabled TTL never enter this method — they
        have no marker by design (byte-identical to v3.23.6 on disk).

        Only the KNOWN preview shapes are upgraded: an absent marker, or a marker
        in ``[MIN_UPGRADEABLE_STATE_FORMAT_VERSION, STATE_FORMAT_VERSION)``. Any
        OTHER sub-current marker (``0``, negative, or an undecodable value) is not
        a recognized v3.24.0 preview — the forward-incompatibility guard is kept
        and ``IncompatibleStateStoreError`` is raised rather than silently
        rewriting a marker whose on-disk layout this build cannot vouch for.
        """
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        raw = metadata_cf.get(STATE_FORMAT_VERSION_KEY, default=None)
        if raw is None:
            version: Optional[int] = None
        else:
            try:
                version = int_from_bytes(cast(bytes, raw))
            except Exception:
                version = -1
        if version is not None and version >= STATE_FORMAT_VERSION:
            return
        if version is None or (
            MIN_UPGRADEABLE_STATE_FORMAT_VERSION <= version < STATE_FORMAT_VERSION
        ):
            # Recognized v3.24.0 preview (absent or an upgradeable lower marker):
            # rewrite the marker to the current version in place (no data change —
            # the value layout and stamp codec are identical) instead of rejecting.
            self._stamp_flip_metadata()
            logger.info(
                "Upgraded on-disk TTL format marker %s->%d in place at path=%s "
                "(v3.24.0 preview warm restart; values unchanged).",
                "absent" if version is None else version,
                STATE_FORMAT_VERSION,
                self._path,
            )
            return
        # A sub-current marker that is NOT a recognized preview shape (below the
        # upgradeable floor, or an undecodable value read back as -1): keep the
        # forward-incompatibility protection rather than rewriting it blindly.
        raise IncompatibleStateStoreError(
            f"On-disk TTL state format version {version} at path={self._path!r} is "
            f"not a recognized v3.24.0 preview (expected {STATE_FORMAT_VERSION}, an "
            f"absent marker, or a marker >= {MIN_UPGRADEABLE_STATE_FORMAT_VERSION} "
            f"and < {STATE_FORMAT_VERSION}); refusing to upgrade it in place."
        )

    def _load_ttl_enabled_flag(self) -> bool:
        """
        Read the persistent ``__ttl_enabled__`` flag from the metadata CF.
        Absent / falsy = legacy mode (the 99% case, byte-identical to
        v3.23.6). Present-and-truthy = the partition flipped into TTL mode
        on a previous flush; resume the v2 stamped path on the next write.
        """
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        raw = metadata_cf.get(TTL_ENABLED_KEY, default=None)
        if raw is None:
            return False
        # Any non-empty bytes value counts as "True" — we currently write
        # ``b"\x01"`` but stay liberal in what we accept.
        return bool(raw)

    def _stamp_flip_metadata(self) -> None:
        """
        Persist the TTL-enabled flag and the format-version marker to the
        metadata CF on disk **outside of a user write batch**. Used by the
        recovery flag-discovery path: when recovery detects a stamped
        replayed value, it flips the partition immediately so the rest of
        replay decodes correctly, and a subsequent process restart picks
        up TTL mode at open time.
        """
        batch = WriteBatch(raw_mode=True)
        metadata_handle = self.get_column_family_handle(METADATA_CF_NAME)
        batch.put(TTL_ENABLED_KEY, b"\x01", metadata_handle)
        batch.put(
            STATE_FORMAT_VERSION_KEY,
            int_to_bytes(STATE_FORMAT_VERSION),
            metadata_handle,
        )
        self._write(batch)
        # The flag is now COMMITTED, so ``write`` no longer has to re-assert it
        # into every batch (see ``_ttl_flag_persisted`` in ``__init__``).
        self._ttl_flag_persisted = True

    def _looks_like_stamped_value(self, value: bytes) -> bool:
        """
        Value-content recognizer for a stamped default-CF value.

        NO LONGER ON THE RECOVERY PATH. Recovery flip-discovery now
        routes purely on the out-of-band ``__ttl_stamped__`` changelog header
        (see ``recover_from_changelog_message``), because this content heuristic
        false-positives on legacy 8-byte epoch-ms values. Retained because
        ``test_backfill_completeness`` spies on it to assert the backfill never
        byte-sniffs; it has no remaining live production caller.

        Conservative recognizer: the value must be at least 8 bytes long,
        and the leading 8 BE bytes must be either:

        - ``SENTINEL_NEVER`` (always-true marker for "never expires"), or
        - a plausible epoch-millisecond expiry — strictly positive and
          smaller than 10^15 ms (≈ year 33658) which comfortably bounds
          any realistic event-time TTL while excluding sentinel collisions
          and most "this is actually serialized user data" false positives.

        False negatives (a flipped store that produced an unrecognizable
        first value) would leave the recovery partition in legacy mode —
        which then writes un-stamped values back to disk and effectively
        clears TTL on that key. The 10^15 ms cap is generous enough that
        this is unlikely in practice; the documented operator action is
        still "delete state directory and let recovery rebuild" if the
        heuristic misfires.
        """
        if len(value) < 8:
            return False
        try:
            stamp, _ = decode_ttl_value(value)
        except ValueError:
            return False
        if stamp == SENTINEL_NEVER:
            return True
        # ~year 33658; far beyond any realistic event-time clock.
        return 0 < stamp < 10**15

    def _main_cf_has_user_data(self) -> bool:
        """
        Return True if the default column family contains at least one
        non-metadata user entry.
        """
        default_cf = self.get_or_create_column_family("default")
        for _ in default_cf.items():
            return True
        return False

    def _load_high_water(self) -> None:
        metadata_cf = self.get_or_create_column_family(METADATA_CF_NAME)
        raw = metadata_cf.get(TTL_HIGH_WATER_KEY, default=None)
        if raw is None:
            return
        try:
            loaded = int_from_bytes(cast(bytes, raw))
        except Exception:
            logger.warning(
                "Failed to decode persisted TTL high-water at %s; "
                "treating it as undefined.",
                self._path,
            )
            return
        if loaded >= _MAX_PLAUSIBLE_STAMP_MS:
            # Implausible-event-time guard on the load path. A store
            # poisoned by an implausibly large high-water
            # persisted to ``TTL_HIGH_WATER_KEY`` before the
            # ``advance_high_water`` guard existed must not reload the poisoned
            # value verbatim: every finite-stamped record would then read as
            # already-expired (``stamp <= _high_water_ms``) and be swept on the
            # next flush — the exact mass-eviction that guard exists to
            # prevent, resurrected across a restart. IGNORE it (leave the
            # high-water undefined) so the store self-heals on the first
            # restart under the fixed build.
            logger.warning(
                "Ignoring implausibly large persisted TTL high-water %d (>= %d) "
                "at path=%s; loading it would poison the read-expiry filter and "
                "the sweep. The high-water re-establishes from the next "
                "timestamped read/write.",
                loaded,
                _MAX_PLAUSIBLE_STAMP_MS,
                self._path,
            )
            return
        self._high_water_ms = loaded

        # Missing or stale hints only cost a full initial seek. Never seek
        # beyond the first timestamp that could still be in the future.
        hint = cast(Optional[bytes], metadata_cf.get(TTL_SWEEP_START_KEY))
        if (
            hint is not None
            and len(hint) >= 16
            and int_from_bytes(hint[:8]) == self._db.latest_sequence_number()
            and hint[8:] <= int_to_bytes(loaded + 1)
        ):
            self._sweep_start = hint[8:]
            self._sweep_sequence = int_from_bytes(hint[:8])

    def _normalize_replay_value(self, value: bytes) -> tuple[bytes, int]:
        """
        Decode a replayed (header-true, stamped) main-CF value into
        ``(stamped_blob, stamp)`` using the SAME strict validator as the live
        read path (``_safe_decode_stamp``).

        - A value that validates as a real stamp round-trips with its original
          stamp (the common case for a header-bearing stamped record).
        - A value that does NOT validate — too short, or an implausible/zero
          stamp — is treated as never-expires and wrapped with the sentinel, so
          it round-trips on read and the latest-record-wins recovery-drop filter
          never discards it.
        - A DOUBLE-WRAPPED value (``outer_stamp||inner_stamp||payload``, i.e. one
          whose payload is ITSELF a TTL stamp under :func:`_stamp_evidence_for`)
          is repaired: the outer stamp is stripped ONCE and the inner
          ``stamp||payload`` lands verbatim, so the store holds a single-stamped
          record and the index entry below points at the record's own original
          expiry.

        **Why the double-wrap repair belongs here.** A quarantined v3.24.0
        census handed to the live wrapping backfill leaves it re-stamping
        already-stamped values AND PRODUCING them to the changelog with the
        ``__ttl_stamped__`` header. Such records are permanent on that topic, so
        every future cold rebuild of that consumer group replays them — and a
        fresh store has no event-time frontier, so the "already expired" replay
        filter cannot drop them either. Landing them verbatim leaves the first
        read handing ``inner_stamp||json`` to the value deserializer: the crash
        loop again. Unwrapping at ingest makes a
        poisoned changelog self-healing and re-usable without re-seeding the
        state, and it is the SAME evidence rule the adoption decision already
        trusts: a payload that is itself an in-window 8-byte stamp followed by
        more bytes is not a shape any legitimate serializer produces. Nothing is
        produced back to the changelog (the poisoned records stay as they are;
        every rebuild repairs them again on the way in).

        Routing through ``_safe_decode_stamp`` (rather than a bare
        ``decode_ttl_value``, which accepted ``stamp==0`` and out-of-range
        prefixes as genuine expiries) aligns recovery with reads: a value the
        read path reports as never-expires is never silently dropped during
        replay (the ``stamp==0`` divergence). Genuinely-unstamped legacy values
        (e.g. from a pre-v2 changelog topic) still round-trip via the sentinel
        wrap, exactly as before.
        """
        decoded = _safe_decode_stamp(value)
        if decoded is None:
            return encode_ttl_value(SENTINEL_NEVER, value), SENTINEL_NEVER
        unwrapped = _unwrap_double_stamp(value, self._now_ms())
        if unwrapped is not None:
            inner_stamp, inner_value = unwrapped
            self._recovery_double_wrap_unwrapped += 1
            return inner_value, inner_stamp
        stamp, _ = decoded
        return value, stamp

    # ------------------------------------------------------------------
    # RocksDB lifecycle.
    # ------------------------------------------------------------------

    def _open_rocksdict(self) -> Rdict:
        options = self._rocksdb_options
        options.create_if_missing(True)
        options.create_missing_column_families(True)

        def _existing_column_families() -> Optional[Dict[str, Options]]:
            # rocksdict applies the options passed to ``Rdict`` only to the
            # column families it *creates*. Existing CFs must be listed in
            # ``column_families=`` and handed the same options explicitly, or
            # every reopen silently drops the configured block cache and bloom
            # filter for them and falls back to rocksdict's defaults (8 MiB
            # cache, no filter policy) — undoing every ``RocksDBOptions``
            # tuning on the second and every subsequent open of a store.
            #
            # Returns ``None`` -- not ``{}`` -- when the CFs cannot be listed, so
            # the caller omits the argument entirely. An empty map is NOT
            # equivalent to omitting it: against a store that does hold CFs it
            # fails with "Invalid argument: Column families not opened: <cf>",
            # a message starting with neither "Corruption" nor "io error" and so
            # matching no recovery path, which would turn a transient listing
            # failure into an un-retried crash loop on a store that opens
            # perfectly well without the argument.
            try:
                return {name: options for name in Rdict.list_cf(self._path, options)}
            except Exception as exc:
                # Broad by necessity: rocksdict raises a bare ``Exception`` here
                # (an "IO error: No such file or directory" for a path with no
                # database), so there is no narrower type to catch. A missing
                # database is the ordinary cold start and must stay quiet; a
                # listing failure against a path that *does* hold one means the
                # configured options will not reach its existing column
                # families, which must never be invisible.
                # Probe for CURRENT, not the directory: the question is "does a
                # database live here", and a leftover empty directory would
                # otherwise warn about options missing column families that do
                # not exist. The corruption path destroys the whole directory,
                # so it correctly takes the debug branch.
                # "Is there a database here?" -- and if we cannot tell, assume
                # there is. ``os.path.exists`` returns False on ANY OSError, so a
                # populated store that is momentarily unstattable (EACCES, a
                # read-only remount, a too-long path) would otherwise be treated
                # as a cold start and opened degraded.
                try:
                    os.stat(os.path.join(self._path, "CURRENT"))
                    db_exists = True
                except FileNotFoundError:
                    db_exists = False
                except OSError:
                    db_exists = True

                if not db_exists:
                    # Ordinary cold start: this open creates the database, and
                    # options apply to every column family it creates.
                    logger.debug(
                        'No column families to list for the store at "%s" (%s); '
                        "it will be created by this open.",
                        self._path,
                        str(exc).strip(),
                    )
                    return None

                # There IS a database and we could not read its column families.
                # Do NOT open without them: rocksdict would then derive them from
                # the persisted OPTIONS file and apply its own defaults -- an
                # 8 MiB block cache and no bloom filters for every existing
                # column family, for the lifetime of the process. That is exactly
                # the silent degradation this whole change exists to remove, and
                # it is invisible once the open succeeds.
                #
                # Propagate instead. A listing failure is normally transient, and
                # rocksdict reports it as "IO error: ...", which is what
                # ``_init_rocksdb`` already retries with backoff -- so a blip
                # self-heals on the next attempt with the options intact, and only
                # a persistent fault fails the open, loudly.
                logger.warning(
                    'Could not list the column families of the store at "%s" '
                    "(%s); not opening it without them, because the configured "
                    "RocksDB options would not reach any pre-existing column "
                    "family.",
                    self._path,
                    str(exc).strip(),
                )
                raise

        # ``_existing_column_families()`` is called inside ``create_rdict``, NOT
        # hoisted: the corruption path below destroys the database and calls
        # ``create_rdict()`` again, and that second attempt must re-read the CF
        # list (now absent) rather than reuse the pre-destroy one.
        # ``_init_rocksdb`` likewise re-invokes this method per lock retry.
        def _open(cfs: Optional[Dict[str, Options]]) -> Rdict:
            if cfs is None:
                # Omitting the argument is the pre-existing open. Note it is NOT
                # a safe fallback in general: rocksdict then derives the column
                # families from the persisted OPTIONS file, and if that read
                # fails it silently degrades to default-CF-only, so the open
                # fails with "Column families not opened" rather than an
                # "IO error: ..." that the caller would retry. Supplying the
                # list explicitly survives that, which is why the caller below
                # re-reads and tries the other form.
                return Rdict(
                    path=self._path,
                    options=options,
                    access_type=AccessType.read_write(),
                )
            return Rdict(
                path=self._path,
                options=options,
                column_families=cfs,
                access_type=AccessType.read_write(),
            )

        def create_rdict() -> Rdict:
            cfs = _existing_column_families()
            try:
                return _open(cfs)
            except Exception as exc:
                if "Column families not opened" not in str(exc):
                    raise
                # Two ways to land here, and this message matches neither the
                # corruption nor the io-error gate, so without a retry it is an
                # un-retried fatal open:
                #
                # 1. The list went stale between listing and opening --
                #    ``list_cf`` takes no LOCK and column families are created
                #    lazily at runtime, so a process sharing this store can add
                #    one inside that window. Re-reading picks the new one up.
                # 2. We opened WITHOUT the argument (``cfs is None``, the listing
                #    having failed) and rocksdict could not read the persisted
                #    OPTIONS, so it saw only the default CF. Supplying the list
                #    explicitly recovers a store the argument-less open cannot
                #    open at all.
                #
                # The list is re-read ONCE. If that read fails, or still yields a
                # list this store will not open with, the error propagates: the
                # only remaining move would be an argument-less open, and on a
                # store that has column families that is the silent 8 MiB /
                # no-bloom-filter degradation this whole change exists to remove.
                # Failing loudly on a store we cannot open correctly beats
                # serving it in the state the bug used to produce.
                retry = _existing_column_families()
                if retry is None:
                    logger.warning(
                        'Could not open the store at "%s" (%s), and its column '
                        "families could not be listed on the retry either; not "
                        "falling back to an open without them, because that "
                        "would silently drop the configured block cache and "
                        "bloom filters for every existing column family.",
                        self._path,
                        str(exc).strip(),
                    )
                    raise
                logger.warning(
                    'Could not open the store at "%s" (%s); re-read its column '
                    "families and retrying the open once.",
                    self._path,
                    str(exc).strip(),
                )
                return _open(retry)

        # TODO: Add docs

        try:
            rdict = create_rdict()
        except Exception as exc:
            if not str(exc).startswith("Corruption"):
                raise
            elif not self._changelog_producer:
                raise RocksDBCorruptedError(
                    f'State store at "{self._path}" is corrupted '
                    f"and cannot be recovered from the changelog topic: "
                    "`use_changelog_topics` is set to False."
                ) from exc
            elif not self._options.on_corrupted_recreate:
                raise RocksDBCorruptedError(
                    f'State store at "{self._path}" is corrupted '
                    f"but may be recovered from the changelog topic. "
                    "`on_corrupted_recreate` is set to False; "
                    "remove the override (or pass "
                    "`rocksdb_options=RocksDBOptions(..., on_corrupted_recreate=True)`) "
                    "to destroy the corrupted state "
                    "and recover it from the changelog."
                ) from exc

            logger.warning(f"Destroying corrupted RocksDB path={self._path}")
            Rdict.destroy(self._path)
            logger.warning(f"Recreating corrupted RocksDB path={self._path}")
            rdict = create_rdict()

        # Ensure metadata column family is created without defining it upfront
        try:
            rdict.get_column_family(METADATA_CF_NAME)
        except Exception as exc:
            if "does not exist" in str(exc):
                rdict.create_column_family(METADATA_CF_NAME, options=options)
            else:
                raise

        return rdict

    def _init_rocksdb(self) -> Rdict:
        attempt = 1
        while True:
            logger.debug(
                f'Opening rocksdb partition on "{self._path}" attempt={attempt}',
            )
            try:
                db = self._open_rocksdict()
                logger.debug(
                    f'Successfully opened rocksdb partition on "{self._path}"',
                )
                return db
            except Exception as exc:
                is_locked = str(exc).lower().startswith("io error")
                if not is_locked:
                    # Every other exit from this loop logs and names the path;
                    # without this an unclassified open failure reaches the
                    # operator as a PartitionAssignmentError whose message may
                    # name a column family but never the store directory.
                    #
                    # ERROR, not WARNING: this is the terminal exit. Errors that
                    # carry their own actionable message (``RocksDBCorruptedError``
                    # says the store may be recoverable from the changelog) are
                    # left to speak for themselves rather than being contradicted
                    # by a line calling them unrecoverable.
                    if not isinstance(exc, QuixException):
                        logger.error(
                            'Failed to open rocksdb partition on "%s": %s',
                            self._path,
                            str(exc).strip(),
                        )
                    raise

                # Shared per-assign open budget: when the acquiring consumer has
                # spent its total RocksDB-open budget for this _on_assign, stop
                # retrying and re-raise the underlying lock error (same failure
                # semantics as retry exhaustion, just triggered by wall-clock).
                # NOT RocksDBOpenAborted - that is reserved for the graceful-stop
                # path, so a deadline overrun keeps today's restart
                # behavior, only sooner.
                if self._open_deadline is not None and self._open_deadline.expired():
                    logger.warning(
                        f"Open budget exhausted for rocksdb partition on "
                        f'"{self._path}"; giving up acquiring the lock after '
                        f"{attempt} attempt(s)."
                    )
                    self._raise_if_locked(exc, attempt)
                    raise

                if self._open_max_retries <= 0 or attempt >= self._open_max_retries:
                    self._raise_if_locked(exc, attempt)
                    raise

                logger.warning(
                    f'Failed to open rocksdb partition on "{self._path}", cannot '
                    f"acquire a lock (attempt {attempt}/{self._open_max_retries}). "
                    f"Retrying in {self._open_retry_backoff}sec."
                )

                attempt += 1

                # Bail before sleeping if the next backoff would cross the shared
                # open deadline, so we don't overrun the budget by a whole
                # backoff. Re-raise the lock error (not RocksDBOpenAborted).
                if self._open_deadline is not None:
                    remaining = self._open_deadline.remaining()
                    if remaining is not None and remaining <= self._open_retry_backoff:
                        logger.warning(
                            f"Open budget for rocksdb partition on "
                            f'"{self._path}" would be exceeded by the next retry; '
                            f"giving up acquiring the lock."
                        )
                        self._raise_if_locked(exc, attempt - 1)
                        raise

                # Wait for the backoff, but bail out immediately if the
                # application is stopping so a lock-waiting instance stays
                # promptly killable instead of sleeping through every retry.
                if self._stop_event is not None:
                    if self._stop_event.wait(self._open_retry_backoff):
                        raise RocksDBOpenAborted(
                            f'Aborted opening rocksdb partition on "{self._path}": '
                            f"the application is stopping"
                        ) from exc
                else:
                    time.sleep(self._open_retry_backoff)

    def _raise_if_locked(self, exc: Exception, attempts: int) -> None:
        """
        Raise :class:`RocksDBLockError` when ``exc`` is a failure to take the
        store's ``LOCK`` file. Other IO errors are retried the same way, but
        they have a different cause, so they are left unchanged.
        """
        # RocksDB reports a lock held by another process as "While lock file:
        # <path>/LOCK: Resource temporarily unavailable", and a lock held by
        # this process as "lock hold by current process, ...". Other errors on
        # the LOCK file (no permission, read-only file system, no lock support
        # on the file system) are not contention, and waiting does not fix them.
        message = str(exc)
        held_by_other_process = (
            "While lock file" in message
            and "Resource temporarily unavailable" in message
        )
        if not held_by_other_process and "lock hold by current process" not in message:
            return
        raise RocksDBLockError(
            f'Cannot open the RocksDB store at "{self._path}": its LOCK file '
            f"is still held after {attempts} attempt(s). Usually "
            f"the previous owner of this partition has not closed the store "
            f"yet (for example it is in a slow commit during a rebalance), or a "
            f"second application instance uses the same state directory. "
            f"To wait longer, increase RocksDBOptions.open_max_retries "
            f"(open_max_retries={self._open_max_retries}) or "
            f"RocksDBOptions.open_retry_backoff "
            f"(open_retry_backoff={self._open_retry_backoff}). During a "
            f"rebalance, the total time to open all stores is also limited to "
            f"a part of max.poll.interval.ms. "
            f"Original error: {str(exc).strip()}"
        ) from exc

    def _update_changelog_offset(self, batch: WriteBatch, offset: int):
        batch.put(
            CHANGELOG_OFFSET_KEY,
            int_to_bytes(offset),
            self.get_column_family_handle(METADATA_CF_NAME),
        )
