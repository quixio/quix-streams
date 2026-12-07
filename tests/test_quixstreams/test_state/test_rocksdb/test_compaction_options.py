"""
Compaction controls in ``RocksDBOptions``.

``to_options()`` sets a fixed list of RocksDB options. These tests cover the
setting that limits background I/O (background jobs) and the
callback that lets an application adjust the ``rocksdict.Options`` object.
"""

import dataclasses
from unittest.mock import MagicMock, patch

import pytest
import rocksdict

from quixstreams.state.rocksdb import RocksDBOptions


def _to_options_spy(options: RocksDBOptions) -> MagicMock:
    """Run ``to_options()`` against a spy and return the spy."""
    spy = MagicMock(wraps=rocksdict.Options(raw_mode=True))
    with patch("quixstreams.state.rocksdb.options.rocksdict.Options") as cls:
        cls.return_value = spy
        assert options.to_options() is spy
    return spy


class TestCompactionOptions:
    def test_defaults_leave_rocksdb_defaults(self):
        spy = _to_options_spy(RocksDBOptions())
        spy.set_max_background_jobs.assert_not_called()

    def test_max_background_jobs_is_applied(self):
        spy = _to_options_spy(RocksDBOptions(max_background_jobs=1))
        spy.set_max_background_jobs.assert_called_once_with(1)

    @pytest.mark.parametrize("value", [0, -1, 2.0])
    def test_values_that_are_not_positive_ints_raise(self, value):
        with pytest.raises(ValueError, match="max_background_jobs"):
            RocksDBOptions(max_background_jobs=value)

    def test_callback_receives_options_last(self):
        calls = []

        def callback(opts):
            calls.append(opts)
            opts.set_max_background_jobs(7)

        spy = _to_options_spy(
            RocksDBOptions(max_background_jobs=1, rocksdict_options_callback=callback)
        )
        assert calls == [spy]
        # The callback runs after the built-in settings, so it wins.
        assert [c.args for c in spy.set_max_background_jobs.call_args_list] == [
            (1,),
            (7,),
        ]

    def test_store_opens_and_works_with_all_controls(self, store_partition_factory):
        options = RocksDBOptions(
            open_max_retries=0,
            max_background_jobs=1,
            rocksdict_options_callback=lambda opts: opts.set_max_subcompactions(1),
        )
        with store_partition_factory(options=options) as partition:
            tx = partition.begin()
            tx.set(key="k", value="v", prefix=b"p")
            tx.prepare(processed_offsets={"topic": 1})
            tx.flush(changelog_offset=1)
            assert partition.begin().get(key="k", prefix=b"p") == "v"


class TestOptionsCompatibility:
    def test_new_fields_are_after_the_existing_ones(self):
        """Positional arguments of earlier releases keep their meaning."""
        names = [field.name for field in dataclasses.fields(RocksDBOptions)]
        assert names[-3:] == [
            "max_background_jobs",
            "rocksdict_options_callback",
            "max_sweep_duration",
        ]
