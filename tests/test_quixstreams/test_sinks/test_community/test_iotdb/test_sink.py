from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

import pytest
from iotdb.utils.exception import (
    IoTDBConnectionException,
    StatementExecutionException,
)
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.utils.Tablet import ColumnType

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
            ({"connection_timeout_ms": 0}, "connection_timeout_ms"),
            ({"host": ""}, "host"),
            ({"host": "http://iotdb:18080"}, "without a scheme"),
            ({"database": ""}, "database"),
            ({"username": ""}, "username"),
            ({"port": 0}, "port"),
            ({"port": 65536}, "port"),
            ({"port": True}, "port"),
        ],
    )
    def test_invalid_arguments(self, kwargs, match):
        arguments = {
            "host": "iotdb",
            "port": 6667,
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
            host="iotdb",
            port=6667,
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
        self, fake_session, sink_factory, start_sink, precision
    ):
        fake_session.timestamp_precision = precision
        sink = start_sink(sink_factory(table="sensor_data"))

        assert sink._server_precision == precision
        assert fake_session.queries == ["SHOW VARIABLES"]

    def test_tree_precision_from_variables(
        self, fake_session, sink_factory, start_sink
    ):
        fake_session.timestamp_precision = "us"
        sink = start_sink(
            sink_factory(database="root.factory", model="tree", device="dev1")
        )

        assert sink._server_precision == "us"
        assert fake_session.queries == ["SHOW VARIABLES"]

    @pytest.mark.parametrize(
        "precision, fraction",
        [("ms", "123"), ("us", "123456"), ("ns", "123456789")],
    )
    def test_precision_falls_back_to_current_timestamp(
        self,
        fake_session,
        sink_factory,
        start_sink,
        insert_statement_error,
        precision,
        fraction,
    ):
        fake_session.timestamp_precision = precision
        fake_session.query_errors["SHOW VARIABLES"] = insert_statement_error(
            "803: No permissions for this operation, please add privilege SYSTEM"
        )
        fake_session.query_results["SHOW CURRENT_TIMESTAMP"] = (
            ["CurrentTimestamp"],
            [[f"2026-01-01T00:00:00.{fraction}+00:00"]],
        )

        sink = start_sink(sink_factory(table="sensor_data"))

        assert sink._server_precision == precision
        assert fake_session.queries == [
            "SHOW VARIABLES",
            "SHOW CURRENT_TIMESTAMP",
        ]

    def test_precision_cannot_be_determined(
        self, fake_session, sink_factory, start_sink, insert_statement_error
    ):
        fake_session.query_errors["SHOW VARIABLES"] = insert_statement_error(
            "803: No permissions"
        )
        fake_session.query_errors["SHOW CURRENT_TIMESTAMP"] = insert_statement_error(
            "803: No permissions"
        )

        sink = sink_factory(table="sensor_data")
        with pytest.raises(IoTDBSinkException, match="server_time_precision"):
            start_sink(sink)
        assert fake_session.closed is True

    def test_table_explicit_precision_skips_detection(
        self, fake_session, sink_factory, start_sink
    ):
        sink = start_sink(sink_factory(table="sensor_data", server_time_precision="us"))

        assert sink._server_precision == "us"
        assert fake_session.queries == []

    def test_tree_explicit_precision_skips_detection(
        self, fake_session, sink_factory, start_sink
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
        assert fake_session.queries == []

    def test_table_session_configuration(self):
        sink = IoTDBSink(
            host="iotdb",
            port=6667,
            database="factory",
            username="root",
            password="root",
            table="sensor_data",
            server_time_precision="ms",
            connection_timeout_ms=1500,
            use_ssl=True,
            ca_certs="/ca.pem",
        )
        with (
            patch(
                "quixstreams.sinks.community.iotdb.sink.TableSessionConfig"
            ) as config_cls,
            patch("quixstreams.sinks.community.iotdb.sink.TableSession") as session_cls,
        ):
            sink.setup()

        config_cls.assert_called_once_with(
            node_urls=["iotdb:6667"],
            username="root",
            password="root",
            database="factory",
            use_ssl=True,
            ca_certs="/ca.pem",
            connection_timeout_in_ms=1500,
        )
        session_cls.assert_called_once_with(config_cls.return_value)

    def test_tree_session_configuration(self):
        sink = IoTDBSink(
            host="iotdb",
            port=6667,
            database="root.factory",
            username="root",
            password="root",
            model="tree",
            device="dev1",
            server_time_precision="ms",
            connection_timeout_ms=1500,
            use_ssl=True,
            ca_certs="/ca.pem",
        )
        with patch("quixstreams.sinks.community.iotdb.sink.Session") as session_cls:
            session = session_cls.return_value
            sink.setup()

        session_cls.assert_called_once_with(
            host="iotdb",
            port=6667,
            user="root",
            password="root",
            use_ssl=True,
            ca_certs="/ca.pem",
            connection_timeout_in_ms=1500,
        )
        session.open.assert_called_once_with(enable_rpc_compression=False)

    def test_tree_open_error_is_raised(self, sink_factory):
        sink = sink_factory(
            database="root.factory",
            model="tree",
            device="dev1",
            server_time_precision="ms",
        )
        with patch("quixstreams.sinks.community.iotdb.sink.Session") as session_cls:
            session_cls.return_value.open.side_effect = IoTDBConnectionException(
                reason="connection refused"
            )
            with pytest.raises(IoTDBSinkException, match="Failed to connect"):
                sink.setup()

    def test_table_constructor_error_is_raised(self, sink_factory):
        sink = sink_factory(table="sensor_data", server_time_precision="ms")
        with (
            patch("quixstreams.sinks.community.iotdb.sink.TableSessionConfig"),
            patch("quixstreams.sinks.community.iotdb.sink.TableSession") as session_cls,
        ):
            session_cls.side_effect = IoTDBConnectionException(
                reason="connection refused"
            )
            with pytest.raises(IoTDBSinkException, match="Failed to connect"):
                sink.setup()

    def test_table_session_auth_error_is_raised(self, sink_factory):
        sink = sink_factory(table="sensor_data", server_time_precision="ms")
        with (
            patch("quixstreams.sinks.community.iotdb.sink.TableSessionConfig"),
            patch("quixstreams.sinks.community.iotdb.sink.TableSession") as session_cls,
        ):
            session_cls.side_effect = StatementExecutionException(
                message="801: WRONG_LOGIN_PASSWORD"
            )
            with pytest.raises(IoTDBSinkException, match="WRONG_LOGIN_PASSWORD"):
                sink.setup()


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
        fake_session,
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

        assert fake_session.insertions[0][1].get_timestamps() == [expected]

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
        fake_session,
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

        assert fake_session.insertions[0][1].get_timestamps() == [expected]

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
        self, fake_session, sink_factory, start_sink, add_records, event_time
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

        assert fake_session.insertions[0][1].get_timestamps() == [expected]

    def test_date_timestamp(self, fake_session, sink_factory, start_sink, add_records):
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

        assert fake_session.insertions[0][1].get_timestamps() == [expected]

    def test_time_setter_callable(
        self, fake_session, sink_factory, start_sink, add_records
    ):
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

        assert fake_session.insertions[0][1].get_timestamps() == [1_739_702_535_000]

    def test_timestamp_that_cannot_be_represented_is_rejected(
        self, fake_session, sink_factory, start_sink, add_records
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
        assert fake_session.insertions == []


class TestValueConversion:
    def test_table_value_types(
        self, fake_session, sink_factory, start_sink, add_records
    ):
        fake_session.table_columns = [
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

        tablet = fake_session.insertions[0][1]
        assert tablet.get_insert_target_name() == "typed"
        assert tablet.get_measurements() == [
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
        assert tablet.get_column_categories() == [
            ColumnType.TAG,
            ColumnType.ATTRIBUTE,
            ColumnType.FIELD,
            ColumnType.FIELD,
            ColumnType.FIELD,
            ColumnType.FIELD,
            ColumnType.FIELD,
            ColumnType.FIELD,
            ColumnType.FIELD,
            ColumnType.FIELD,
            ColumnType.FIELD,
            ColumnType.FIELD,
        ]
        assert tablet.get_data_types() == [
            TSDataType.STRING,
            TSDataType.STRING,
            TSDataType.INT32,
            TSDataType.INT64,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
            TSDataType.BOOLEAN,
            TSDataType.STRING,
            TSDataType.TEXT,
            TSDataType.TIMESTAMP,
            TSDataType.DATE,
            TSDataType.BLOB,
        ]
        assert tablet.get_values() == [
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
                date(2025, 2, 16),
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
                {"nested": "value"},
                TypeError,
                "must be a string or bytes",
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
        fake_session,
        sink_factory,
        start_sink,
        add_records,
        column,
        value,
        exception,
        match,
    ):
        fake_session.table_columns = [("time", "TIMESTAMP", "TIME"), column]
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
        assert fake_session.insertions == []

    def test_date_from_datetime(
        self, fake_session, sink_factory, start_sink, add_records
    ):
        fake_session.table_columns = [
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

        assert fake_session.insertions[0][1].get_values() == [[date(2025, 2, 16)]]

    def test_unknown_schema_type_is_rejected(
        self, fake_session, sink_factory, start_sink, add_records
    ):
        fake_session.table_columns = [
            ("time", "TIMESTAMP", "TIME"),
            ("k", "STRING", "FIELD"),
            ("v", "VECTOR", "FIELD"),
        ]
        sink = start_sink(sink_factory(table="typed"))
        add_records(sink, [{"value": {"k": "x", "v": 1}}])

        with pytest.raises(IoTDBSinkException, match="unsupported data type"):
            sink.flush()


class TestReviewedConversions:
    @pytest.fixture
    def typed_sink(self, fake_session, sink_factory, start_sink):
        def inner(*columns):
            fake_session.table_columns = [
                ("time", "TIMESTAMP", "TIME"),
                ("k", "STRING", "FIELD"),
                *columns,
            ]
            return start_sink(sink_factory(table="typed", server_time_precision="ms"))

        return inner

    @pytest.mark.parametrize(
        "value, expected",
        [
            (20240229, date(2024, 2, 29)),
            (19700101, date(1970, 1, 1)),
            (date(2024, 2, 29), date(2024, 2, 29)),
            ("2024-02-29", date(2024, 2, 29)),
            # Timezone-aware values keep their own calendar date (no UTC shift)
            ("2024-01-01T23:00:00-05:00", date(2024, 1, 1)),
            (
                datetime(2024, 1, 1, 23, tzinfo=timezone(timedelta(hours=-5))),
                date(2024, 1, 1),
            ),
            ("2024-01-01T01:00:00+09:00", date(2024, 1, 1)),
            ("2024-01-01T23:30:00Z", date(2024, 1, 1)),
            (datetime(2024, 1, 1, 23, 30), date(2024, 1, 1)),
        ],
    )
    def test_date_values(self, fake_session, typed_sink, add_records, value, expected):
        sink = typed_sink(("day", "DATE", "FIELD"))
        add_records(sink, [{"value": {"k": "x", "day": value}}])

        sink.flush()

        assert fake_session.insertions[0][1].get_values() == [["x", expected]]

    @pytest.mark.parametrize(
        "value, exception",
        [
            (20240230, ValueError),
            (20231301, ValueError),
            (2024, ValueError),
            (-20240101, ValueError),
            (99991232, ValueError),
            (True, TypeError),
            (date(999, 12, 31), ValueError),
        ],
    )
    def test_invalid_date_values(
        self, fake_session, typed_sink, add_records, value, exception
    ):
        sink = typed_sink(("day", "DATE", "FIELD"))
        add_records(sink, [{"value": {"k": "x", "day": value}}])

        with pytest.raises(exception, match="DATE"):
            sink.flush()
        assert fake_session.insertions == []

    @pytest.mark.parametrize(
        "value, expected",
        [
            (3.4028235e38, 3.4028235e38),
            (-3.4028235e38, -3.4028235e38),
            (3.4028234663852886e38, 3.4028234663852886e38),
            (1e-50, 1e-50),
        ],
    )
    def test_float_bounds(self, fake_session, typed_sink, add_records, value, expected):
        sink = typed_sink(("f", "FLOAT", "FIELD"))
        add_records(sink, [{"value": {"k": "x", "f": value}}])

        sink.flush()

        assert fake_session.insertions[0][1].get_values() == [["x", expected]]

    @pytest.mark.parametrize("value", [3.4028236e38, -3.5e38, 10**39])
    def test_float_overflow_is_rejected(
        self, fake_session, typed_sink, add_records, value
    ):
        sink = typed_sink(("f", "FLOAT", "FIELD"))
        add_records(sink, [{"value": {"k": "x", "f": value}}])

        with pytest.raises(ValueError, match="out of range for FLOAT"):
            sink.flush()
        assert fake_session.insertions == []

    def test_blob_accepts_strings_and_bytes(
        self, fake_session, typed_sink, add_records
    ):
        sink = typed_sink(("b", "BLOB", "FIELD"))
        add_records(
            sink,
            [
                {"value": {"k": "text", "b": "hello"}},
                {"value": {"k": "raw", "b": b"hello"}},
            ],
        )

        sink.flush()

        assert fake_session.insertions[0][1].get_values() == [
            ["text", "hello"],
            ["raw", b"hello"],
        ]
