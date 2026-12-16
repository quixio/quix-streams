from datetime import timedelta
from itertools import count

import pytest
from rocksdict import ReadOptions

from quixstreams.state.rocksdb import RocksDBOptions
from quixstreams.state.rocksdb.metadata import TTL_INDEX_CF_NAME
from quixstreams.state.rocksdb.partition import RocksDBStorePartition


@pytest.mark.parametrize("tombstones", [True, False])
def test_sweep_seek_after_expiry(tmp_path, tombstones, monkeypatch):
    options = RocksDBOptions(
        ttl_changelog_tombstones=tombstones, max_evictions_per_flush=1
    )
    path = str(tmp_path / "db")
    db = RocksDBStorePartition(path, options=options)
    offsets = count(1)

    def checkpoint(timestamp, *keys, commit=True):
        offset = next(offsets)
        tx = db.begin()
        for key in keys:
            tx.set(
                key=key,
                value=True,
                prefix=b"test",
                timestamp=timestamp,
                ttl=timedelta(milliseconds=100),
            )
        tx.prepare(processed_offsets={"test": offset})
        if commit:
            tx.flush(changelog_offset=offset)

    def expiries():
        index = db.get_or_create_column_family(TTL_INDEX_CF_NAME)
        return [int.from_bytes(key[:8], "big") for key in index.keys()]

    try:
        checkpoint(1000, "a", "b")
        start = db._sweep_start
        checkpoint(1100, "tick", commit=False)
        assert db._sweep_start == start
        assert expiries() == [1100, 1100]

        def fail_write(batch):
            raise OSError("injected batch failure")

        with monkeypatch.context() as patch:
            patch.setattr(db, "_write", fail_write)
            with pytest.raises(OSError, match="injected batch failure"):
                checkpoint(1100, "tick")
        db.close()
        db = RocksDBStorePartition(path, options=options)
        assert db._sweep_start == start
        assert expiries() == [1100, 1100]

        checkpoint(1100, "tick")
        assert expiries() == [1100, 1200]
        first_unvisited = next(
            iter(db.get_or_create_column_family(TTL_INDEX_CF_NAME).keys())
        )
        assert db._sweep_start == first_unvisited
        db.close()
        db = RocksDBStorePartition(path, options=options)
        assert db._sweep_start == first_unvisited
        checkpoint(1100, "tick")
        assert expiries() == [1200]
        assert db._sweep_start == (1101).to_bytes(8, "big")

        checkpoint(950, "late")
        assert expiries() == [1050, 1200]
        db.close()
        db = RocksDBStorePartition(path, options=options)
        assert db._sweep_start.startswith((1050).to_bytes(8, "big"))
        checkpoint(950, "late")  # Refresh at the same expiry during the sweep.
        assert expiries() == [1050, 1200]
        checkpoint(1100, "tick")
        assert expiries() == [1200]
    finally:
        db.close()

    db = RocksDBStorePartition(path, options=options)
    try:
        assert db._sweep_start == (1101).to_bytes(8, "big")
        checkpoint(1200, "next")
        assert expiries() == [1300]
    finally:
        db.close()


def test_reopen_ignores_sweep_start_after_untracked_write(tmp_path):
    path = str(tmp_path / "db")
    options = RocksDBOptions()
    db = RocksDBStorePartition(path, options=options)
    try:
        tx = db.begin()
        tx.set(
            key="key",
            value=True,
            prefix=b"test",
            timestamp=1000,
            ttl=timedelta(milliseconds=100),
        )
        tx.prepare(processed_offsets={"test": 1})
        tx.flush(changelog_offset=1)
        assert db._sweep_start

        # Simulate an older writer inserting an earlier index entry without
        # knowing about the persisted seek position.
        db.get_or_create_column_family(TTL_INDEX_CF_NAME).put(
            (900).to_bytes(8, "big") + b"ghost", b""
        )
    finally:
        db.close()

    db = RocksDBStorePartition(path, options=options)
    try:
        assert db._sweep_start == b""
    finally:
        db.close()


@pytest.mark.parametrize("tombstones", [True, False])
@pytest.mark.parametrize("during_prepare", [False, True])
def test_untracked_write_before_flush(tmp_path, tombstones, during_prepare):
    path = str(tmp_path / "db")
    options = RocksDBOptions(ttl_changelog_tombstones=tombstones)
    db = RocksDBStorePartition(path, options=options)
    ghost = (900).to_bytes(8, "big") + b"ghost"

    def checkpoint(offset):
        tx = db.begin()
        tx.set(
            key="tick",
            value=True,
            prefix=b"test",
            timestamp=1000,
            ttl=timedelta(milliseconds=100),
        )
        tx.prepare(processed_offsets={"test": offset})
        if offset == 2 and during_prepare:
            db.get_or_create_column_family(TTL_INDEX_CF_NAME).put(ghost, b"")
        tx.flush(changelog_offset=offset)

    try:
        checkpoint(1)
        if not during_prepare:
            db.get_or_create_column_family(TTL_INDEX_CF_NAME).put(ghost, b"")
        checkpoint(2)
    finally:
        db.close()

    db = RocksDBStorePartition(path, options=options)
    try:
        checkpoint(3)
        assert db.get_or_create_column_family(TTL_INDEX_CF_NAME).get(ghost) is None
    finally:
        db.close()


@pytest.mark.parametrize("tombstones", [True, False])
def test_incomplete_sweep_does_not_commit_progress(tmp_path, tombstones, monkeypatch):
    path = str(tmp_path / "db")
    options = RocksDBOptions(ttl_changelog_tombstones=tombstones)
    db = RocksDBStorePartition(path, options=options)

    def checkpoint(timestamp):
        tx = db.begin()
        tx.set(
            key=str(timestamp),
            value=True,
            prefix=b"test",
            timestamp=timestamp,
            ttl=timedelta(milliseconds=100),
        )
        tx.prepare(processed_offsets={"test": timestamp})
        tx.flush(changelog_offset=timestamp)

    try:
        checkpoint(1000)
        for n in range(50):
            db.get_or_create_column_family(TTL_INDEX_CF_NAME).delete(
                (1002).to_bytes(8, "big") + bytes([n])
            )
        # Force a real RocksDB Incomplete status on the initial seek.
        opts = ReadOptions()
        opts.set_max_skippable_internal_keys(2)
        with monkeypatch.context() as patch:
            patch.setattr(
                "quixstreams.state.rocksdb.partition.ReadOptions", lambda: opts
            )
            with pytest.raises(Exception, match="(?i)incomplete"):
                checkpoint(1100)
        assert db.get_changelog_offset() == 1000
    finally:
        db.close()

    db = RocksDBStorePartition(path, options=options)
    try:
        checkpoint(1200)
        index = db.get_or_create_column_family(TTL_INDEX_CF_NAME)
        assert [int.from_bytes(k[:8], "big") for k in index.keys()] == [1300]
        del index
    finally:
        db.close()
