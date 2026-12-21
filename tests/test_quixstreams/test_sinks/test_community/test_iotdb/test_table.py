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

    assert len(server.insert_requests) == 1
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
        "timestamps": [1_739_702_535_000, 1_739_702_536_000],
        "values": [
            ["d1", "EU", "M1", 21.5, 50.5, True],
            ["2", "EU", None, 22.0, None, False],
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
