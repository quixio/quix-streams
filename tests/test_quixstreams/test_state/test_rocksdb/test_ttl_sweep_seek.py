from datetime import timedelta
from itertools import count

import pytest

from quixstreams.state.rocksdb import RocksDBOptions
from quixstreams.state.rocksdb.metadata import TTL_INDEX_CF_NAME
from quixstreams.state.rocksdb.partition import RocksDBStorePartition


@pytest.mark.parametrize("tombstones", [True, False])
def test_sweep_seek_after_expiry(tmp_path, tombstones):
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

        checkpoint(1100, "tick")
        assert expiries() == [1100, 1200]
        assert db._sweep_start == next(
            iter(db.get_or_create_column_family(TTL_INDEX_CF_NAME).keys())
        )
        checkpoint(1100, "tick")
        assert expiries() == [1200]
        assert db._sweep_start == (1101).to_bytes(8, "big")

        checkpoint(950, "late")
        assert expiries() == [1050, 1200]
        checkpoint(950, "late")  # Refresh at the same expiry during the sweep.
        assert expiries() == [1050, 1200]
        checkpoint(1100, "tick")
        assert expiries() == [1200]
    finally:
        db.close()

    db = RocksDBStorePartition(path, options=options)
    try:
        assert db._sweep_start == b""
        checkpoint(1200, "next")
        assert expiries() == [1300]
    finally:
        db.close()
