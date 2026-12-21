import httpx
import pytest

from quixstreams.sinks import SinkBackpressureError
from quixstreams.sinks.community.iotdb import IoTDBSinkException


def test_table_payload(server, sink_factory, start_sink, add_records):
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
    assert len(server.insert_requests) == 2
    assert server.insert_requests[1][1] == {
        "database": "factory",
        "table": "sensor_data",
        "column_names": ["device_id", "region", "temperature", "status"],
        "column_categories": ["TAG", "TAG", "FIELD", "FIELD"],
        "data_types": ["STRING", "STRING", "FLOAT", "BOOLEAN"],
        "timestamps": [1_739_702_536_000],
        "values": [["2", "EU", 22.0, False]],
    }
    path, payload = server.insert_requests[0]
    assert path == "/rest/table/v1/insertTablet"
    assert payload == {
        "database": "factory",
        "table": "sensor_data",
        "column_names": [
            "device_id",
            "region",
            "model",
            "temperature",
            "humidity",
            "status",
        ],
        "column_categories": [
            "TAG",
            "TAG",
            "ATTRIBUTE",
            "FIELD",
            "FIELD",
            "FIELD",
        ],
        "data_types": [
            "STRING",
            "STRING",
            "STRING",
            "FLOAT",
            "DOUBLE",
            "BOOLEAN",
        ],
        "timestamps": [1_739_702_535_000],
        "values": [
            ["d1", "EU", "M1", 21.5, 50.5, True],
        ],
    }


def test_table_callable_groups_records(server, sink_factory, start_sink, add_records):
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

    assert [payload["table"] for _, payload in server.insert_requests] == [
        "alpha",
        "beta",
    ]
    assert server.insert_requests[0][1]["timestamps"] == [
        1_739_702_535_000,
        1_739_702_537_000,
    ]
    assert server.insert_requests[1][1]["timestamps"] == [1_739_702_536_000]


def test_table_chunking(server, sink_factory, start_sink, add_records):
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

    assert len(server.insert_requests) == 2
    assert server.insert_requests[0][1]["timestamps"] == [
        1_739_702_535_000,
        1_739_702_535_001,
    ]
    assert server.insert_requests[1][1]["timestamps"] == [1_739_702_535_002]


def test_table_schema_is_cached(server, sink_factory, start_sink, add_records):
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

    descriptions = [
        payload["sql"]
        for _, payload in server.query_requests
        if payload["sql"].startswith("DESC ")
    ]
    assert len(descriptions) == 1


def test_table_no_matching_columns(server, sink_factory, start_sink, add_records):
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(
        sink,
        [
            {
                "value": {"unknown": "value"},
                "timestamp": 1_739_702_535_000,
            }
        ],
    )

    with pytest.raises(ValueError, match="No fields from the record match"):
        sink.flush()
    assert server.insert_requests == []


def test_table_duplicate_case_insensitive_keys(
    server, sink_factory, start_sink, add_records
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
                },
                "timestamp": 1_739_702_535_000,
            }
        ],
    )

    with pytest.raises(ValueError, match="multiple keys matching column"):
        sink.flush()
    assert server.insert_requests == []


def test_table_insert_error_evicts_schema(
    server, sink_factory, start_sink, add_records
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
    server.insert_responses.append(
        httpx.Response(200, json={"code": 700, "message": "insert failed"})
    )

    with pytest.raises(IoTDBSinkException, match="insert failed") as exc_info:
        sink.flush()
    assert exc_info.value.code == 700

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

    descriptions = [
        payload["sql"]
        for _, payload in server.query_requests
        if payload["sql"].startswith("DESC ")
    ]
    assert len(descriptions) == 2


def test_table_schema_query_error(server, sink_factory, start_sink, add_records):
    server.query_responses[("/rest/table/v1/query", 'DESC "sensor_data"')] = (
        httpx.Response(
            200,
            json={
                "code": 550,
                "message": "Table 'factory.sensor_data' does not exist.",
            },
        )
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


@pytest.mark.parametrize(
    "retry_after, expected",
    [
        ("7", 7.0),
        (None, 30.0),
    ],
)
def test_table_backpressure(
    server,
    sink_factory,
    start_sink,
    add_records,
    retry_after,
    expected,
):
    headers = {"Retry-After": retry_after} if retry_after is not None else {}
    server.insert_responses.append(
        httpx.Response(
            503,
            headers=headers,
            json={"code": 500, "message": "thrift service is unavailable"},
        )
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

    with pytest.raises(SinkBackpressureError) as exc_info:
        sink.flush()
    assert exc_info.value.retry_after == expected


def test_table_http_error(server, sink_factory, start_sink, add_records):
    server.insert_responses.append(
        httpx.Response(
            401,
            json={"code": 801, "message": "WRONG_LOGIN_PASSWORD"},
        )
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

    with pytest.raises(IoTDBSinkException, match="WRONG_LOGIN_PASSWORD") as exc_info:
        sink.flush()
    assert exc_info.value.status_code == 401


def test_table_attribute_sets_are_split(server, sink_factory, start_sink, add_records):
    server.table_columns = [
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
        (payload["column_names"], payload["values"])
        for _, payload in server.insert_requests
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
    server, sink_factory, start_sink, add_records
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

    assert [len(payload["values"]) for _, payload in server.insert_requests] == [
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
    server, sink_factory, start_sink, add_records, record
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
    assert server.insert_requests == []


def test_table_invalid_record_fails_before_any_write(
    server, sink_factory, start_sink, add_records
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
    assert server.insert_requests == []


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
@pytest.mark.parametrize("status_code", [200, 500])
def test_table_overload_codes_are_backpressure(
    server, sink_factory, start_sink, add_records, code, name, status_code
):
    server.insert_responses.append(
        httpx.Response(status_code, json={"code": code, "message": name})
    )
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(sink, [{"value": {"device_id": "d1", "temperature": 1.0}}])

    with pytest.raises(SinkBackpressureError) as exc_info:
        sink.flush()
    assert exc_info.value.retry_after == 30.0


@pytest.mark.parametrize(
    "error",
    [
        httpx.ConnectError("connection refused"),
        httpx.ReadTimeout("timed out"),
        httpx.ConnectTimeout("timed out"),
        httpx.RemoteProtocolError("server disconnected"),
    ],
)
def test_table_transport_errors_are_backpressure(
    server, sink_factory, start_sink, add_records, error
):
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(sink, [{"value": {"device_id": "d1", "temperature": 1.0}}])

    def fail(request):
        if request.url.path == "/rest/table/v1/insertTablet":
            raise error
        return server.handle(request)

    sink._client = httpx.Client(transport=httpx.MockTransport(fail))

    with pytest.raises(SinkBackpressureError) as exc_info:
        sink.flush()
    assert exc_info.value.retry_after == 30.0


def test_table_schema_transport_error_is_backpressure(
    server, sink_factory, start_sink, add_records
):
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(sink, [{"value": {"device_id": "d1", "temperature": 1.0}}])

    def fail(request):
        raise httpx.ConnectError("connection refused")

    sink._client = httpx.Client(transport=httpx.MockTransport(fail))

    with pytest.raises(SinkBackpressureError):
        sink.flush()


def test_setup_transport_error_is_not_backpressure(server, sink_factory, start_sink):
    server_handle = server.handle

    def fail(request):
        if request.url.path == "/rest/table/v1/query":
            raise httpx.ConnectError("connection refused")
        return server_handle(request)

    server.handle = fail
    try:
        with pytest.raises(IoTDBSinkException, match="Failed to send data"):
            start_sink(sink_factory(table="sensor_data", server_time_precision="ms"))
    finally:
        server.handle = server_handle


def test_table_non_overload_error_code_is_raised(
    server, sink_factory, start_sink, add_records
):
    server.insert_responses.append(
        httpx.Response(200, json={"code": 507, "message": "No Field column present"})
    )
    sink = start_sink(sink_factory(table="sensor_data"))
    add_records(sink, [{"value": {"device_id": "d1", "temperature": 1.0}}])

    with pytest.raises(IoTDBSinkException, match="No Field column present"):
        sink.flush()
