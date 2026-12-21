import time
from datetime import date, datetime, timezone

import httpx
import pytest

from quixstreams.sinks.community.iotdb import IoTDBSink, IoTDBSinkException


class TestInit:
    @pytest.mark.parametrize(
        "kwargs, match",
        [
            ({"model": "invalid"}, "Invalid 'model'"),
            ({"time_precision": "hours"}, "Invalid 'time_precision'"),
            ({"server_time_precision": "s"}, "Invalid 'server_time_precision'"),
            ({"model": "table", "table": None}, "'table' is required"),
            ({"model": "tree", "table": None}, "'device' is required"),
            ({"model": "table", "device": "dev1"}, "'device'"),
            ({"model": "tree", "device": "dev1"}, "'table'"),
            ({"batch_size": 0}, "batch_size"),
            ({"request_timeout_ms": 0}, "request_timeout_ms"),
            ({"host": ""}, "host"),
            ({"database": ""}, "database"),
        ],
    )
    def test_invalid_arguments(self, kwargs, match):
        arguments = {
            "host": "http://iotdb:18080",
            "database": "factory",
            "username": "root",
            "password": "root",
            "table": "sensor_data",
        }
        arguments.update(kwargs)
        with pytest.raises(ValueError, match=match):
            IoTDBSink(**arguments)

    def test_add_rejects_non_mapping(self):
        sink = IoTDBSink(
            host="http://iotdb:18080",
            database="factory",
            username="root",
            password="root",
            table="sensor_data",
        )
        with pytest.raises(TypeError, match="supports only dictionaries"):
            sink.add(
                value="not-a-dict",
                key=None,
                timestamp=0,
                headers=(),
                topic="test-topic",
                partition=0,
                offset=0,
            )


class TestSetup:
    @pytest.mark.parametrize("precision", ["ms", "us", "ns"])
    def test_table_precision_from_variables(
        self, server, sink_factory, start_sink, precision
    ):
        server.timestamp_precision = precision
        sink = start_sink(sink_factory(table="sensor_data"))

        assert sink._server_precision == precision
        assert server.query_requests[0][1]["sql"] == "SHOW VARIABLES"

    @pytest.mark.parametrize(
        "multiplier, expected",
        [
            (1, "ms"),
            (1_000, "us"),
            (1_000_000, "ns"),
        ],
    )
    def test_table_precision_falls_back_to_now(
        self, server, sink_factory, start_sink, multiplier, expected
    ):
        server.query_responses[("/rest/table/v1/query", "SHOW VARIABLES")] = (
            httpx.Response(
                200,
                json={
                    "code": 803,
                    "message": "No permissions for this operation, please add privilege SYSTEM",
                },
            )
        )
        server.now = int(time.time() * 1000) * multiplier

        sink = start_sink(sink_factory(table="sensor_data"))

        assert sink._server_precision == expected
        sqls = [payload["sql"] for _, payload in server.query_requests]
        assert any(sql.startswith("SELECT now()") for sql in sqls)

    def test_table_explicit_precision_skips_detection(
        self, server, sink_factory, start_sink
    ):
        sink = start_sink(sink_factory(table="sensor_data", server_time_precision="us"))

        assert sink._server_precision == "us"
        assert [payload["sql"] for _, payload in server.query_requests] == [
            "SHOW VERSION"
        ]

    def test_table_auth_error_is_raised(self, server, sink_factory, start_sink):
        server.query_responses[("/rest/table/v1/query", "SHOW VARIABLES")] = (
            httpx.Response(200, json={"code": 801, "message": "WRONG_LOGIN_PASSWORD"})
        )
        sink = sink_factory(table="sensor_data")

        with pytest.raises(IoTDBSinkException, match="WRONG_LOGIN_PASSWORD"):
            start_sink(sink)

    def test_tree_precision_from_variables(self, server, sink_factory, start_sink):
        server.timestamp_precision = "us"
        sink = start_sink(
            sink_factory(database="root.factory", model="tree", device="dev1")
        )

        assert sink._server_precision == "us"
        assert server.query_requests[0][0] == "/rest/v2/query"
        assert server.query_requests[0][1]["sql"] == "SHOW VARIABLES"

    def test_tree_requires_explicit_precision_without_system_privilege(
        self, server, sink_factory, start_sink
    ):
        server.query_responses[("/rest/v2/query", "SHOW VARIABLES")] = httpx.Response(
            200,
            json={
                "code": 803,
                "message": "No permissions for this operation, please add privilege SYSTEM",
            },
        )
        sink = sink_factory(database="root.factory", model="tree", device="dev1")

        with pytest.raises(IoTDBSinkException, match="server_time_precision"):
            start_sink(sink)

    def test_tree_explicit_precision_skips_detection(
        self, server, sink_factory, start_sink
    ):
        sink = start_sink(
            sink_factory(
                database="root.factory",
                model="tree",
                device="dev1",
                server_time_precision="ns",
            )
        )

        assert sink._server_precision == "ns"
        assert [payload["sql"] for _, payload in server.query_requests] == [
            "SHOW VERSION"
        ]

    def test_ping_unavailable(self, server, sink_factory, start_sink):
        server.ping_response = httpx.Response(
            503,
            json={"code": 500, "message": "thrift service is unavailable"},
        )
        sink = sink_factory(table="sensor_data")

        with pytest.raises(IoTDBSinkException, match="unavailable"):
            start_sink(sink)


class TestTimestampConversion:
    @pytest.mark.parametrize(
        "server_precision, expected",
        [
            ("ms", 1_739_702_535_000),
            ("us", 1_739_702_535_000_000),
            ("ns", 1_739_702_535_000_000_000),
        ],
    )
    def test_kafka_timestamp(
        self,
        server,
        sink_factory,
        start_sink,
        add_records,
        server_precision,
        expected,
    ):
        sink = start_sink(
            sink_factory(
                table="sensor_data",
                server_time_precision=server_precision,
            )
        )
        add_records(
            sink,
            [
                {
                    "value": {"device_id": "d1", "temperature": 1.0},
                    "timestamp": 1_739_702_535_000,
                }
            ],
        )

        sink.flush()

        assert server.insert_requests[0][1]["timestamps"] == [expected]

    @pytest.mark.parametrize(
        "time_precision, raw_timestamp, expected",
        [
            ("s", 1_739_702_535, 1_739_702_535_000),
            ("ms", 1_739_702_535_000, 1_739_702_535_000),
            ("us", 1_739_702_535_000_000, 1_739_702_535_000),
            ("ns", 1_739_702_535_000_000_000, 1_739_702_535_000),
        ],
    )
    def test_integer_timestamp_from_record(
        self,
        server,
        sink_factory,
        start_sink,
        add_records,
        time_precision,
        raw_timestamp,
        expected,
    ):
        sink = start_sink(
            sink_factory(
                table="sensor_data",
                server_time_precision="ms",
                time_precision=time_precision,
                time_setter="event_time",
            )
        )
        add_records(
            sink,
            [
                {
                    "value": {
                        "device_id": "d1",
                        "temperature": 1.0,
                        "event_time": raw_timestamp,
                    },
                    "timestamp": 0,
                }
            ],
        )

        sink.flush()

        assert server.insert_requests[0][1]["timestamps"] == [expected]

    @pytest.mark.parametrize(
        "event_time",
        [
            datetime(2025, 2, 16, 12, 0, tzinfo=timezone.utc),
            datetime(2025, 2, 16, 12, 0),
            "2025-02-16T12:00:00Z",
            "2025-02-16T12:00:00+00:00",
        ],
    )
    def test_datetime_and_string_timestamps(
        self,
        server,
        sink_factory,
        start_sink,
        add_records,
        event_time,
    ):
        expected = int(
            datetime(2025, 2, 16, 12, 0, tzinfo=timezone.utc).timestamp() * 1000
        )
        sink = start_sink(
            sink_factory(
                table="sensor_data",
                server_time_precision="ms",
                time_setter="event_time",
            )
        )
        add_records(
            sink,
            [
                {
                    "value": {
                        "device_id": "d1",
                        "temperature": 1.0,
                        "event_time": event_time,
                    },
                    "timestamp": 0,
                }
            ],
        )

        sink.flush()

        assert server.insert_requests[0][1]["timestamps"] == [expected]

    def test_date_timestamp(self, server, sink_factory, start_sink, add_records):
        expected = int(datetime(2025, 2, 16, tzinfo=timezone.utc).timestamp() * 1000)
        sink = start_sink(
            sink_factory(
                table="sensor_data",
                server_time_precision="ms",
                time_setter="event_time",
            )
        )
        add_records(
            sink,
            [
                {
                    "value": {
                        "device_id": "d1",
                        "temperature": 1.0,
                        "event_time": date(2025, 2, 16),
                    },
                    "timestamp": 0,
                }
            ],
        )

        sink.flush()

        assert server.insert_requests[0][1]["timestamps"] == [expected]

    def test_time_setter_callable(self, server, sink_factory, start_sink, add_records):
        sink = start_sink(
            sink_factory(
                table="sensor_data",
                server_time_precision="ms",
                time_setter=lambda row: row["event_time"],
            )
        )
        add_records(
            sink,
            [
                {
                    "value": {
                        "device_id": "d1",
                        "temperature": 1.0,
                        "event_time": 1_739_702_535_000,
                    },
                    "timestamp": 0,
                }
            ],
        )

        sink.flush()

        assert server.insert_requests[0][1]["timestamps"] == [1_739_702_535_000]

    def test_timestamp_that_cannot_be_represented_is_rejected(
        self, server, sink_factory, start_sink, add_records
    ):
        sink = start_sink(
            sink_factory(
                table="sensor_data",
                server_time_precision="ms",
                time_setter="event_time",
            )
        )
        add_records(
            sink,
            [
                {
                    "value": {
                        "device_id": "d1",
                        "temperature": 1.0,
                        "event_time": datetime(
                            2025,
                            2,
                            16,
                            12,
                            0,
                            0,
                            123_456,
                            tzinfo=timezone.utc,
                        ),
                    },
                    "timestamp": 0,
                }
            ],
        )

        with pytest.raises(ValueError, match="cannot be represented exactly"):
            sink.flush()
        assert server.insert_requests == []


class TestValueConversion:
    def test_table_value_types(self, server, sink_factory, start_sink, add_records):
        server.table_columns = [
            ("time", "TIMESTAMP", "TIME"),
            ("tag", "STRING", "TAG"),
            ("attr", "STRING", "ATTRIBUTE"),
            ("i32", "INT32", "FIELD"),
            ("i64", "INT64", "FIELD"),
            ("f", "FLOAT", "FIELD"),
            ("d", "DOUBLE", "FIELD"),
            ("bo", "BOOLEAN", "FIELD"),
            ("s", "STRING", "FIELD"),
            ("txt", "TEXT", "FIELD"),
            ("ts", "TIMESTAMP", "FIELD"),
            ("day", "DATE", "FIELD"),
            ("blob", "BLOB", "FIELD"),
        ]
        sink = start_sink(sink_factory(table="typed"))
        add_records(
            sink,
            [
                {
                    "value": {
                        "tag": 123,
                        "attr": "model-1",
                        "i32": 1,
                        "i64": 2,
                        "f": 3.5,
                        "d": 4.5,
                        "bo": True,
                        "s": "string",
                        "txt": "text",
                        "ts": 1_739_702_535_123,
                        "day": "2025-02-16",
                        "blob": "blob-value",
                    },
                    "timestamp": 1_739_702_535_000,
                }
            ],
        )

        sink.flush()

        payload = server.insert_requests[0][1]
        assert payload["column_names"] == [
            "tag",
            "attr",
            "i32",
            "i64",
            "f",
            "d",
            "bo",
            "s",
            "txt",
            "ts",
            "day",
            "blob",
        ]
        assert payload["column_categories"] == [
            "TAG",
            "ATTRIBUTE",
            "FIELD",
            "FIELD",
            "FIELD",
            "FIELD",
            "FIELD",
            "FIELD",
            "FIELD",
            "FIELD",
            "FIELD",
            "FIELD",
        ]
        assert payload["data_types"] == [
            "STRING",
            "STRING",
            "INT32",
            "INT64",
            "FLOAT",
            "DOUBLE",
            "BOOLEAN",
            "STRING",
            "TEXT",
            "TIMESTAMP",
            "DATE",
            "BLOB",
        ]
        assert payload["values"] == [
            [
                "123",
                "model-1",
                1,
                2,
                3.5,
                4.5,
                True,
                "string",
                "text",
                1_739_702_535_123,
                20_250_216,
                "blob-value",
            ]
        ]

    @pytest.mark.parametrize(
        "column, value, exception, match",
        [
            (("i32", "INT32", "FIELD"), 2**31, ValueError, "out of range"),
            (("i32", "INT32", "FIELD"), 1.5, TypeError, "must be an integer"),
            (("f", "FLOAT", "FIELD"), float("nan"), ValueError, "must be finite"),
            (("f", "FLOAT", "FIELD"), 3.5e38, ValueError, "out of range"),
            (("bo", "BOOLEAN", "FIELD"), "true", TypeError, "must be a boolean"),
            (("s", "STRING", "FIELD"), 1, TypeError, "must be a string"),
            (
                ("ts", "TIMESTAMP", "FIELD"),
                "not-a-date",
                ValueError,
                "Invalid TIMESTAMP value",
            ),
            (
                ("day", "DATE", "FIELD"),
                "not-a-date",
                ValueError,
                "Invalid DATE value",
            ),
            (
                ("blob", "BLOB", "FIELD"),
                b"bytes",
                TypeError,
                "JSON serializable",
            ),
            (
                ("tag", "STRING", "TAG"),
                {"nested": "value"},
                TypeError,
                "must be a scalar",
            ),
        ],
    )
    def test_invalid_values(
        self,
        server,
        sink_factory,
        start_sink,
        add_records,
        column,
        value,
        exception,
        match,
    ):
        server.table_columns = [("time", "TIMESTAMP", "TIME"), column]
        sink = start_sink(sink_factory(table="typed"))
        add_records(
            sink,
            [
                {
                    "value": {column[0]: value},
                    "timestamp": 1_739_702_535_000,
                }
            ],
        )

        with pytest.raises(exception, match=match):
            sink.flush()
        assert server.insert_requests == []

    def test_date_from_datetime(self, server, sink_factory, start_sink, add_records):
        server.table_columns = [
            ("time", "TIMESTAMP", "TIME"),
            ("day", "DATE", "FIELD"),
        ]
        sink = start_sink(sink_factory(table="typed"))
        add_records(
            sink,
            [
                {
                    "value": {"day": datetime(2025, 2, 16, 12, tzinfo=timezone.utc)},
                    "timestamp": 1_739_702_535_000,
                }
            ],
        )

        sink.flush()

        assert server.insert_requests[0][1]["values"] == [[20_250_216]]
