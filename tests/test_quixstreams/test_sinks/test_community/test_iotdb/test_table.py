import pytest
from iotdb.utils.exception import (
    IoTDBConnectionException,
    StatementExecutionException,
)
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.utils.Tablet import ColumnType

from quixstreams.sinks import SinkBackpressureError
from quixstreams.sinks.community.iotdb import IoTDBSinkException


def test_table_payload(fake_session, sink_factory, start_sink, add_records):
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(
        sink,
        [
            {
                "value": {
                    "device_id": "d1",
                    "region": "EU",
                    "model": "M1",
                    "temperature": 21.5,
                    "humidity": 50.5,
                    "status": True,
                    "ignored": "value",
                },
                "timestamp": 1_739_702_535_000,
            },
            {
                "value": {
                    "device_id": 2,
                    "region": "EU",
                    "temperature": 22.0,
                    "status": False,
                },
                "timestamp": 1_739_702_536_000,
            },
        ],
    )

    sink.flush()

    # Rows are split by the ATTRIBUTE columns they set, so the second row does
    # not send a null "model" attribute.
    assert [method for method, _ in fake_session.insertions] == ["insert", "insert"]
    second = fake_session.insertions[1][1]
    assert second.get_insert_target_name() == "sensor_data"
    assert second.get_measurements() == [
        "device_id",
        "region",
        "temperature",
        "status",
    ]
    assert second.get_column_categories() == [
        ColumnType.TAG,
        ColumnType.TAG,
        ColumnType.FIELD,
        ColumnType.FIELD,
    ]
    assert second.get_data_types() == [
        TSDataType.STRING,
        TSDataType.STRING,
        TSDataType.FLOAT,
        TSDataType.BOOLEAN,
    ]
    assert second.get_timestamps() == [1_739_702_536_000]
    assert second.get_values() == [["2", "EU", 22.0, False]]

    first = fake_session.insertions[0][1]
    assert first.get_measurements() == [
        "device_id",
        "region",
        "model",
        "temperature",
        "humidity",
        "status",
    ]
    assert first.get_column_categories() == [
        ColumnType.TAG,
        ColumnType.TAG,
        ColumnType.ATTRIBUTE,
        ColumnType.FIELD,
        ColumnType.FIELD,
        ColumnType.FIELD,
    ]
    assert first.get_data_types() == [
        TSDataType.STRING,
        TSDataType.STRING,
        TSDataType.STRING,
        TSDataType.FLOAT,
        TSDataType.DOUBLE,
        TSDataType.BOOLEAN,
    ]
    assert first.get_timestamps() == [1_739_702_535_000]
    assert first.get_values() == [
        ["d1", "EU", "M1", 21.5, 50.5, True],
    ]


def test_table_callable_groups_records(
    fake_session, sink_factory, start_sink, add_records
):
    sink = start_sink(sink_factory(table=lambda value: value["table_name"]))
    add_records(
        sink,
        [
            {
                "value": {
                    "table_name": "alpha",
                    "device_id": "d1",
                    "temperature": 20.0,
                },
                "timestamp": 1_739_702_535_000,
            },
            {
                "value": {
                    "table_name": "beta",
                    "device_id": "d2",
                    "temperature": 21.0,
                },
                "timestamp": 1_739_702_536_000,
            },
            {
                "value": {
                    "table_name": "alpha",
                    "device_id": "d3",
                    "temperature": 22.0,
                },
                "timestamp": 1_739_702_537_000,
            },
        ],
    )

    sink.flush()

    assert [
        tablet.get_insert_target_name() for _, tablet in fake_session.insertions
    ] == ["alpha", "beta"]
    assert fake_session.insertions[0][1].get_timestamps() == [
        1_739_702_535_000,
        1_739_702_537_000,
    ]
    assert fake_session.insertions[1][1].get_timestamps() == [1_739_702_536_000]


def test_table_chunking(fake_session, sink_factory, start_sink, add_records):
    sink = start_sink(sink_factory(table="sensor_data", batch_size=2))
    add_records(
        sink,
        [
            {
                "value": {"device_id": f"d{i}", "temperature": float(i)},
                "timestamp": 1_739_702_535_000 + i,
            }
            for i in range(3)
        ],
    )

    sink.flush()

    assert len(fake_session.insertions) == 2
    assert fake_session.insertions[0][1].get_timestamps() == [
        1_739_702_535_000,
        1_739_702_535_001,
    ]
    assert fake_session.insertions[1][1].get_timestamps() == [1_739_702_535_002]


def test_table_schema_is_cached(fake_session, sink_factory, start_sink, add_records):
    sink = start_sink(sink_factory(table="sensor_data"))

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
    add_records(
        sink,
        [
            {
                "value": {"device_id": "d2", "temperature": 2.0},
                "timestamp": 1_739_702_536_000,
            }
        ],
    )
    sink.flush()

    assert fake_session.queries.count('DESC "sensor_data"') == 1


def test_table_no_matching_columns(fake_session, sink_factory, start_sink, add_records):
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(sink, [{"value": {"unknown": "value"}}])

    with pytest.raises(ValueError, match="No fields from the record match"):
        sink.flush()
    assert fake_session.insertions == []


def test_table_duplicate_case_insensitive_keys(
    fake_session, sink_factory, start_sink, add_records
):
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(
        sink,
        [
            {
                "value": {
                    "Device_ID": "d1",
                    "device_id": "d2",
                    "temperature": 1.0,
                }
            }
        ],
    )

    with pytest.raises(ValueError, match="multiple keys matching column"):
        sink.flush()
    assert fake_session.insertions == []


def test_table_insert_error_evicts_schema(
    fake_session, sink_factory, start_sink, add_records
):
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(
        sink,
        [
            {
                "value": {"device_id": "d1", "temperature": 1.0},
                "timestamp": 1_739_702_535_000,
            }
        ],
    )
    fake_session.insert_errors.append(
        StatementExecutionException(message="700: insert failed")
    )

    with pytest.raises(IoTDBSinkException, match="insert failed"):
        sink.flush()

    add_records(
        sink,
        [
            {
                "value": {"device_id": "d2", "temperature": 2.0},
                "timestamp": 1_739_702_536_000,
            }
        ],
    )
    sink.flush()

    assert fake_session.queries.count('DESC "sensor_data"') == 2


def test_table_schema_query_error(fake_session, sink_factory, start_sink, add_records):
    fake_session.query_errors['DESC "sensor_data"'] = StatementExecutionException(
        message="550: Table 'factory.sensor_data' does not exist."
    )
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(
        sink,
        [
            {
                "value": {"device_id": "d1", "temperature": 1.0},
                "timestamp": 1_739_702_535_000,
            }
        ],
    )

    with pytest.raises(IoTDBSinkException, match="does not exist"):
        sink.flush()


def test_table_attribute_sets_are_split(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.table_columns = [
        ("time", "TIMESTAMP", "TIME"),
        ("device_id", "STRING", "TAG"),
        ("model", "STRING", "ATTRIBUTE"),
        ("vendor", "STRING", "ATTRIBUTE"),
        ("temperature", "FLOAT", "FIELD"),
    ]
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(
        sink,
        [
            {"value": {"device_id": "d1", "model": "M1", "temperature": 1.0}},
            {"value": {"device_id": "d2", "temperature": 2.0}},
            {"value": {"device_id": "d3", "model": None, "temperature": 3.0}},
            {
                "value": {
                    "device_id": "d4",
                    "model": "M4",
                    "vendor": "V",
                    "temperature": 4.0,
                }
            },
            {"value": {"device_id": "d5", "model": "M5", "temperature": 5.0}},
        ],
    )

    sink.flush()

    tablets = [
        (tablet.get_measurements(), tablet.get_values())
        for _, tablet in fake_session.insertions
    ]
    assert tablets == [
        (
            ["device_id", "model", "temperature"],
            [["d1", "M1", 1.0], ["d5", "M5", 5.0]],
        ),
        (["device_id", "temperature"], [["d2", 2.0], ["d3", 3.0]]),
        (
            ["device_id", "model", "vendor", "temperature"],
            [["d4", "M4", "V", 4.0]],
        ),
    ]


def test_table_attribute_split_respects_batch_size(
    fake_session, sink_factory, start_sink, add_records
):
    sink = start_sink(sink_factory(table="sensor_data", batch_size=2))
    add_records(
        sink,
        [
            {"value": {"device_id": f"d{i}", "model": "M", "temperature": 1.0}}
            for i in range(3)
        ]
        + [{"value": {"device_id": "x", "temperature": 1.0}}],
    )

    sink.flush()

    assert [tablet.get_row_number() for _, tablet in fake_session.insertions] == [
        2,
        1,
        1,
    ]


@pytest.mark.parametrize(
    "record",
    [
        {"device_id": "d1"},
        {"device_id": "d1", "model": "M1"},
        {"device_id": "d1", "region": "EU", "model": None},
    ],
)
def test_table_record_without_field_is_rejected(
    fake_session, sink_factory, start_sink, add_records, record
):
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(
        sink,
        [
            {"value": {"device_id": "ok", "temperature": 1.0}, "offset": 10},
            {"value": record, "offset": 11},
        ],
    )

    with pytest.raises(ValueError, match="does not contain any FIELD column") as exc:
        sink.flush()
    assert "offset=11" in str(exc.value)
    assert fake_session.insertions == []


def test_table_invalid_record_fails_before_any_write(
    fake_session, sink_factory, start_sink, add_records
):
    sink = start_sink(sink_factory(table=lambda value: value["table"]))
    add_records(
        sink,
        [
            {"value": {"table": "a", "device_id": "d1", "temperature": 1.0}},
            {"value": {"table": "b", "device_id": "d2", "temperature": "bad"}},
        ],
    )

    with pytest.raises(TypeError, match="must be a number"):
        sink.flush()
    assert fake_session.insertions == []


@pytest.mark.parametrize(
    "code, name",
    [
        (602, "STORAGE_ENGINE_NOT_READY"),
        (606, "WRITE_PROCESS_REJECT"),
        (712, "INTERNAL_REQUEST_TIME_OUT"),
        (1701, "NUM_REQUESTS_EXCEEDED"),
        (1704, "NUM_WRITE_REQUESTS_EXCEEDED"),
        (1705, "WRITE_SIZE_EXCEEDED"),
    ],
)
def test_table_overload_codes_are_backpressure(
    fake_session, sink_factory, start_sink, add_records, code, name
):
    fake_session.insert_errors.append(
        StatementExecutionException(message=f"{code}: {name}")
    )
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(sink, [{"value": {"device_id": "d1", "temperature": 1.0}}])

    with pytest.raises(SinkBackpressureError) as exc_info:
        sink.flush()
    assert exc_info.value.retry_after == 30.0


def test_table_connection_error_is_backpressure(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.insert_errors.append(
        IoTDBConnectionException(reason="connection refused")
    )
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(sink, [{"value": {"device_id": "d1", "temperature": 1.0}}])

    with pytest.raises(SinkBackpressureError) as exc_info:
        sink.flush()
    assert exc_info.value.retry_after == 30.0


def test_table_schema_connection_error_is_backpressure(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.query_errors['DESC "sensor_data"'] = IoTDBConnectionException(
        reason="connection refused"
    )
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(sink, [{"value": {"device_id": "d1", "temperature": 1.0}}])

    with pytest.raises(SinkBackpressureError):
        sink.flush()


def test_table_non_overload_error_code_is_raised(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.insert_errors.append(
        StatementExecutionException(message="507: No Field column present")
    )
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(sink, [{"value": {"device_id": "d1", "temperature": 1.0}}])

    with pytest.raises(IoTDBSinkException, match="No Field column present"):
        sink.flush()
