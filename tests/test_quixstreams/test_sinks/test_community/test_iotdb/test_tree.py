import httpx
import pytest

from quixstreams.sinks.community.iotdb import IoTDBSinkException


def test_tree_payload(server, sink_factory, start_sink, add_records):
    server.devices = {
        "root.factory.dev1": False,
        "root.factory.dev2": True,
    }
    server.timeseries = {
        "root.factory.dev1": [
            ("temperature", "FLOAT"),
            ("humidity", "DOUBLE"),
        ],
        "root.factory.dev2": [
            ("temperature", "FLOAT"),
            ("humidity", "DOUBLE"),
        ],
    }
    sink = start_sink(
        sink_factory(
            database="root.factory",
            model="tree",
            device=lambda value: value["device_id"],
        )
    )
    add_records(
        sink,
        [
            {
                "value": {
                    "device_id": "dev1",
                    "temperature": 21.5,
                    "humidity": 50.5,
                },
                "timestamp": 1_739_702_535_000,
            },
            {
                "value": {
                    "device_id": "dev1",
                    "temperature": 22.5,
                },
                "timestamp": 1_739_702_536_000,
            },
            {
                "value": {
                    "device_id": "dev2",
                    "temperature": 23.5,
                    "humidity": 51.5,
                },
                "timestamp": 1_739_702_537_000,
            },
        ],
    )

    sink.flush()

    assert [path for path, _ in server.insert_requests] == [
        "/rest/v2/insertTablet",
        "/rest/v2/insertTablet",
    ]
    assert server.insert_requests[0][1] == {
        "device": "root.factory.dev1",
        "measurements": ["temperature", "humidity"],
        "data_types": ["FLOAT", "DOUBLE"],
        "timestamps": [1_739_702_535_000, 1_739_702_536_000],
        "values": [[21.5, 22.5], [50.5, None]],
        "is_aligned": False,
    }
    assert server.insert_requests[1][1] == {
        "device": "root.factory.dev2",
        "measurements": ["temperature", "humidity"],
        "data_types": ["FLOAT", "DOUBLE"],
        "timestamps": [1_739_702_537_000],
        "values": [[23.5], [51.5]],
        "is_aligned": True,
    }
    sqls = [payload["sql"] for _, payload in server.query_requests]
    assert "SHOW DEVICES root.factory.dev1" in sqls
    assert "SHOW TIMESERIES root.factory.dev1.**" in sqls


def test_tree_chunking(server, sink_factory, start_sink, add_records):
    sink = start_sink(
        sink_factory(
            database="root.factory",
            model="tree",
            device="dev1",
            batch_size=2,
        )
    )
    add_records(
        sink,
        [
            {
                "value": {"temperature": float(i)},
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


def test_tree_measurement_matching_is_case_sensitive(
    server, sink_factory, start_sink, add_records
):
    server.devices = {"root.factory.dev1": False}
    server.timeseries = {"root.factory.dev1": [("Temperature", "FLOAT")]}
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(
        sink,
        [
            {
                "value": {"temperature": 1.0},
                "timestamp": 1_739_702_535_000,
            }
        ],
    )

    with pytest.raises(ValueError, match="No measurements from the record match"):
        sink.flush()
    assert server.insert_requests == []


def test_tree_missing_device(server, sink_factory, start_sink, add_records):
    server.devices = {}
    server.timeseries = {}
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(
        sink,
        [
            {
                "value": {"temperature": 1.0},
                "timestamp": 1_739_702_535_000,
            }
        ],
    )

    with pytest.raises(IoTDBSinkException, match="does not exist"):
        sink.flush()
    assert server.insert_requests == []


def test_tree_device_without_timeseries(server, sink_factory, start_sink, add_records):
    server.devices = {"root.factory.dev1": False}
    server.timeseries = {}
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(
        sink,
        [
            {
                "value": {"temperature": 1.0},
                "timestamp": 1_739_702_535_000,
            }
        ],
    )

    with pytest.raises(IoTDBSinkException, match="does not have any timeseries"):
        sink.flush()
    assert server.insert_requests == []


def test_tree_insert_error_evicts_schema(server, sink_factory, start_sink, add_records):
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(
        sink,
        [
            {
                "value": {"temperature": 1.0},
                "timestamp": 1_739_702_535_000,
            }
        ],
    )
    server.insert_responses.append(
        httpx.Response(200, json={"code": 700, "message": "insert failed"})
    )

    with pytest.raises(IoTDBSinkException, match="insert failed"):
        sink.flush()

    add_records(
        sink,
        [
            {
                "value": {"temperature": 2.0},
                "timestamp": 1_739_702_536_000,
            }
        ],
    )
    sink.flush()

    sqls = [payload["sql"] for _, payload in server.query_requests]
    assert sqls.count("SHOW DEVICES root.factory.dev1") == 2
    assert sqls.count("SHOW TIMESERIES root.factory.dev1.**") == 2
