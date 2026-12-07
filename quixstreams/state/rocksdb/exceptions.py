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


class RocksDBLockError(StateError):
    """
    Raised when a store cannot be opened because another process still holds
    its ``LOCK`` file after all open retries.
    """
