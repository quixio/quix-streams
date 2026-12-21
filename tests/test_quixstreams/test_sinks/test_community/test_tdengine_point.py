from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("dateutil")

from quixstreams.sinks.community.tdengine.point import Point

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class TestPointTime:
    @pytest.mark.parametrize(
        "precision, to_precision",
        [
            ("ns", lambda us: us * 1000),
            ("us", lambda us: us),
            ("ms", lambda us: us // 1000),
            ("s", lambda us: us // 1000000),
        ],
    )
    def test_datetime_is_converted_exactly(self, precision, to_precision):
        # These datetimes lost one unit when the nanoseconds were divided
        # as floats and then truncated
        times = [
            datetime(2026, 1, 12, 5, 0, 25, 796752, tzinfo=timezone.utc),
            datetime(2026, 3, 1, 12, 0, 0, 1, tzinfo=timezone.utc),
            datetime(2026, 7, 9, 23, 59, 59, 999999, tzinfo=timezone.utc),
        ]
        for time in times:
            point = Point("m").field("f", 1).time(time, write_precision=precision)
            line = point.to_line_protocol()
            expected = to_precision((time - EPOCH) // timedelta(microseconds=1))
            assert line == f"m f=1i {expected}"

    def test_string_time_is_converted_exactly(self):
        point = (
            Point("m")
            .field("f", 1)
            .time("2026-01-12T05:00:25.796752+00:00", write_precision="us")
        )
        assert point.to_line_protocol() == "m f=1i 1768194025796752"
