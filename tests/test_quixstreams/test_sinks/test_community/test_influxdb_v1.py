import datetime
from unittest.mock import MagicMock

import pytest
from influxdb import InfluxDBClient

from quixstreams.sinks.community.influxdb1 import InfluxDB1Sink


@pytest.fixture()
def influxdb1_sink_factory():
    def factory(client_mock: MagicMock, **kwargs) -> InfluxDB1Sink:
        sink = InfluxDB1Sink(
            host="", database="test", measurement="measurement", **kwargs
        )
        sink._client = client_mock
        return sink

    return factory


def _add(sink: InfluxDB1Sink, value: dict):
    sink.add(
        value=value,
        key="key",
        timestamp=1234567890123,
        headers=[],
        topic="test-topic",
        partition=0,
        offset=1,
    )


class TestInfluxDB1Sink:
    @pytest.mark.parametrize(
        "time_precision, client_precision, time",
        (
            ("s", "s", 1625140800),
            ("ms", "ms", 1625140800123),
            ("us", "u", 1625140800123456),
            ("ns", "n", 1625140800123456789),
        ),
    )
    def test_int_timestamp_precision(
        self, influxdb1_sink_factory, time_precision, client_precision, time
    ):
        client_mock = MagicMock(spec_set=InfluxDBClient)
        sink = influxdb1_sink_factory(
            client_mock, time_setter="time", time_precision=time_precision
        )
        value = {"int_key": 10, "time": time}
        _add(sink, value)
        sink.flush()

        client_mock.write_points.assert_called_once_with(
            points=[
                {
                    "measurement": "measurement",
                    "tags": {},
                    "fields": value,
                    "time": time,
                }
            ],
            time_precision=client_precision,
        )

    @pytest.mark.parametrize("time_precision, expected", (("us", 16), ("ns", 19)))
    def test_invalid_int_timestamp(
        self, influxdb1_sink_factory, time_precision, expected
    ):
        """
        Integer timestamps must match the precision length else raise an error.
        """
        client_mock = MagicMock(spec_set=InfluxDBClient)
        sink = influxdb1_sink_factory(client_mock, time_precision=time_precision)
        _add(sink, {"int_key": 10})
        with pytest.raises(
            ValueError,
            match=f'"{time_precision}" expects a {expected}-digit integer epoch, got 13',
        ):
            sink.flush()

    @pytest.mark.parametrize(
        "time",
        (
            "2021-07-01T00:00:00Z",
            datetime.datetime(2021, 7, 1, tzinfo=datetime.timezone.utc),
            datetime.datetime(2021, 7, 1),
        ),
    )
    def test_valid_timestamps(self, influxdb1_sink_factory, time, caplog):
        client_mock = MagicMock(spec_set=InfluxDBClient)
        sink = influxdb1_sink_factory(client_mock, time_setter="time")
        _add(sink, {"int_key": 10, "time": time})
        with caplog.at_level("INFO"):
            sink.flush()
        assert f"min_timestamp={time}" in caplog.text
        assert f"max_timestamp={time}" in caplog.text
        client_mock.write_points.assert_called_once()
