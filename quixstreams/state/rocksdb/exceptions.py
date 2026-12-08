from quixstreams.exceptions import PartitionAssignmentError
from quixstreams.state.exceptions import IncompatibleStateStoreError, StateError

__all__ = (
    "RocksDBCorruptedError",
    "RocksDBLockError",
    "RocksDBOpenAborted",
    "IncompatibleStateStoreError",
)


class RocksDBCorruptedError(StateError): ...


class RocksDBOpenAborted(StateError):
    """
    Raised when the open-retry loop is aborted because the application is
    stopping, instead of sleeping through the remaining retries.
    """


class RocksDBLockError(StateError, PartitionAssignmentError):
    """
    Raised when a store cannot be opened because another process still holds
    its ``LOCK`` file after all open retries.

    Stores are opened when partitions are assigned, so it is also a
    ``PartitionAssignmentError``: the consumer always re-raises it and never
    passes it to the ``on_consumer_error`` callback, as it did with the raw
    RocksDB error before this class existed.
    """
