import httpx
import pytest

from quixstreams.sinks import SinkBackpressureError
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
    assert "SHOW TIMESERIES root.factory.dev1.*" in sqls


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
    assert sqls.count("SHOW TIMESERIES root.factory.dev1.*") == 2


def test_tree_quotes_device_and_measurement_names(
    server, sink_factory, start_sink, add_records
):
    server.devices = {
        "root.factory.`d-3`": False,
        "root.factory.`123`": True,
        "root.factory.设备": False,
        "root.factory.`a``b`": False,
    }
    server.timeseries = {
        "root.factory.`d-3`": [("`a-b`", "DOUBLE"), ("ok", "DOUBLE")],
        "root.factory.`123`": [("v", "DOUBLE")],
        "root.factory.设备": [("v", "DOUBLE")],
        "root.factory.`a``b`": [("v", "DOUBLE")],
    }
    sink = start_sink(
        sink_factory(
            database="root.factory",
            model="tree",
            device=lambda value: value["device"],
            server_time_precision="ms",
        )
    )
    add_records(
        sink,
        [
            {"value": {"device": "d-3", "a-b": 1.0, "ok": 2.0}},
            {"value": {"device": "`d-3`", "a-b": 3.0}},
            {"value": {"device": "123", "v": 4.0}},
            {"value": {"device": "设备", "v": 5.0}},
            {"value": {"device": "`a``b`", "v": 6.0}},
        ],
    )

    sink.flush()

    payloads = [payload for _, payload in server.insert_requests]
    assert [(p["device"], p["measurements"], p["values"]) for p in payloads] == [
        ("root.factory.`d-3`", ["`a-b`", "ok"], [[1.0, 3.0], [2.0, None]]),
        ("root.factory.`123`", ["v"], [[4.0]]),
        ("root.factory.`设备`", ["v"], [[5.0]]),
        ("root.factory.`a``b`", ["v"], [[6.0]]),
    ]
    assert payloads[1]["is_aligned"] is True
    sqls = [payload["sql"] for _, payload in server.query_requests]
    assert "SHOW DEVICES root.factory.`d-3`" in sqls
    assert "SHOW TIMESERIES root.factory.`d-3`.*" in sqls
    assert "SHOW DEVICES root.factory.`设备`" in sqls


def test_tree_ignores_measurements_of_child_devices(
    server, sink_factory, start_sink, add_records
):
    server.devices = {"root.factory.dev1": False, "root.factory.dev1.sub": False}
    server.timeseries = {
        "root.factory.dev1": [("temperature", "FLOAT")],
        "root.factory.dev1.sub": [("x", "DOUBLE")],
    }
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(sink, [{"value": {"temperature": 1.0, "sub.x": 2.0, "x": 3.0}}])

    sink.flush()

    assert server.insert_requests[0][1]["measurements"] == ["temperature"]
    assert server.insert_requests[0][1]["values"] == [[1.0]]


def test_tree_no_matching_measurement_lists_device_measurements(
    server, sink_factory, start_sink, add_records
):
    server.devices = {"root.factory.dev1": False}
    server.timeseries = {"root.factory.dev1": [("`a-b`", "DOUBLE")]}
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(sink, [{"value": {"a_b": 1.0}, "offset": 7}])

    with pytest.raises(ValueError, match=r"device measurements: \['a-b'\]") as exc:
        sink.flush()
    assert "offset=7" in str(exc.value)
    assert server.insert_requests == []


@pytest.mark.parametrize("device", ["d`x", "`unterminated", "a..b", "a.`b`c"])
def test_tree_invalid_device_path(
    server, sink_factory, start_sink, add_records, device
):
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device=device)
    )
    add_records(sink, [{"value": {"temperature": 1.0}}])

    with pytest.raises(ValueError, match="tree path"):
        sink.flush()
    assert server.insert_requests == []


def test_tree_overload_code_is_backpressure(
    server, sink_factory, start_sink, add_records
):
    server.insert_responses.append(
        httpx.Response(200, json={"code": 606, "message": "WRITE_PROCESS_REJECT"})
    )
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(sink, [{"value": {"temperature": 1.0}}])

    with pytest.raises(SinkBackpressureError):
        sink.flush()
