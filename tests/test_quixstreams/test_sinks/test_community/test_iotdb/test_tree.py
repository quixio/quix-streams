import pytest
from iotdb.utils.exception import StatementExecutionException
from iotdb.utils.IoTDBConstants import TSDataType

from quixstreams.sinks import SinkBackpressureError
from quixstreams.sinks.community.iotdb import IoTDBSinkException


def test_tree_payload(fake_session, sink_factory, start_sink, add_records):
    fake_session.devices = {
        "root.factory.dev1": False,
        "root.factory.dev2": True,
    }
    fake_session.timeseries = {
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

    assert [method for method, _ in fake_session.insertions] == [
        "insert_tablet",
        "insert_aligned_tablet",
    ]
    dev1 = fake_session.insertions[0][1]
    assert dev1.get_insert_target_name() == "root.factory.dev1"
    assert dev1.get_measurements() == ["temperature", "humidity"]
    assert dev1.get_data_types() == [TSDataType.FLOAT, TSDataType.DOUBLE]
    assert dev1.get_timestamps() == [
        1_739_702_535_000,
        1_739_702_536_000,
    ]
    assert dev1.get_values() == [[21.5, 50.5], [22.5, None]]

    dev2 = fake_session.insertions[1][1]
    assert dev2.get_insert_target_name() == "root.factory.dev2"
    assert dev2.get_measurements() == ["temperature", "humidity"]
    assert dev2.get_data_types() == [TSDataType.FLOAT, TSDataType.DOUBLE]
    assert dev2.get_timestamps() == [1_739_702_537_000]
    assert dev2.get_values() == [[23.5, 51.5]]

    assert "SHOW DEVICES root.factory.dev1" in fake_session.queries
    assert "SHOW TIMESERIES root.factory.dev1.*" in fake_session.queries


def test_tree_chunking(fake_session, sink_factory, start_sink, add_records):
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

    assert len(fake_session.insertions) == 2
    assert fake_session.insertions[0][1].get_timestamps() == [
        1_739_702_535_000,
        1_739_702_535_001,
    ]
    assert fake_session.insertions[1][1].get_timestamps() == [1_739_702_535_002]


def test_tree_measurement_matching_is_case_sensitive(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.devices = {"root.factory.dev1": False}
    fake_session.timeseries = {"root.factory.dev1": [("Temperature", "FLOAT")]}
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(sink, [{"value": {"temperature": 1.0}}])

    with pytest.raises(ValueError, match="No measurements from the record match"):
        sink.flush()
    assert fake_session.insertions == []


def test_tree_missing_device(fake_session, sink_factory, start_sink, add_records):
    fake_session.devices = {}
    fake_session.timeseries = {}
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(sink, [{"value": {"temperature": 1.0}}])

    with pytest.raises(IoTDBSinkException, match="does not exist"):
        sink.flush()
    assert fake_session.insertions == []


def test_tree_device_without_timeseries(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.devices = {"root.factory.dev1": False}
    fake_session.timeseries = {}
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(sink, [{"value": {"temperature": 1.0}}])

    with pytest.raises(IoTDBSinkException, match="does not have any timeseries"):
        sink.flush()
    assert fake_session.insertions == []


def test_tree_insert_error_evicts_schema(
    fake_session, sink_factory, start_sink, add_records
):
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
    fake_session.insert_errors.append(
        StatementExecutionException(message="700: insert failed")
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

    assert fake_session.queries.count("SHOW DEVICES root.factory.dev1") == 2
    assert fake_session.queries.count("SHOW TIMESERIES root.factory.dev1.*") == 2


def test_tree_quotes_device_and_measurement_names(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.devices = {
        "root.factory.`d-3`": False,
        "root.factory.`123`": True,
        "root.factory.设备": False,
        "root.factory.`a``b`": False,
    }
    fake_session.timeseries = {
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

    tablets = [
        (
            method,
            tablet.get_insert_target_name(),
            tablet.get_measurements(),
            tablet.get_values(),
        )
        for method, tablet in fake_session.insertions
    ]
    assert tablets == [
        (
            "insert_tablet",
            "root.factory.`d-3`",
            ["`a-b`", "ok"],
            [[1.0, 2.0], [3.0, None]],
        ),
        (
            "insert_aligned_tablet",
            "root.factory.`123`",
            ["v"],
            [[4.0]],
        ),
        (
            "insert_tablet",
            "root.factory.`设备`",
            ["v"],
            [[5.0]],
        ),
        (
            "insert_tablet",
            "root.factory.`a``b`",
            ["v"],
            [[6.0]],
        ),
    ]
    assert "SHOW DEVICES root.factory.`d-3`" in fake_session.queries
    assert "SHOW TIMESERIES root.factory.`d-3`.*" in fake_session.queries
    assert "SHOW DEVICES root.factory.`设备`" in fake_session.queries


def test_tree_ignores_measurements_of_child_devices(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.devices = {
        "root.factory.dev1": False,
        "root.factory.dev1.sub": False,
    }
    fake_session.timeseries = {
        "root.factory.dev1": [("temperature", "FLOAT")],
        "root.factory.dev1.sub": [("x", "DOUBLE")],
    }
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(sink, [{"value": {"temperature": 1.0, "sub.x": 2.0, "x": 3.0}}])

    sink.flush()

    tablet = fake_session.insertions[0][1]
    assert tablet.get_measurements() == ["temperature"]
    assert tablet.get_values() == [[1.0]]


def test_tree_no_matching_measurement_lists_device_measurements(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.devices = {"root.factory.dev1": False}
    fake_session.timeseries = {"root.factory.dev1": [("`a-b`", "DOUBLE")]}
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(sink, [{"value": {"a_b": 1.0}, "offset": 7}])

    with pytest.raises(ValueError, match=r"device measurements: \['a-b'\]") as exc:
        sink.flush()
    assert "offset=7" in str(exc.value)
    assert fake_session.insertions == []


@pytest.mark.parametrize("device", ["d`x", "`unterminated", "a..b", "a.`b`c"])
def test_tree_invalid_device_path(
    fake_session, sink_factory, start_sink, add_records, device
):
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device=device)
    )
    add_records(sink, [{"value": {"temperature": 1.0}}])

    with pytest.raises(ValueError, match="tree path"):
        sink.flush()
    assert fake_session.insertions == []


def test_tree_overload_code_is_backpressure(
    fake_session, sink_factory, start_sink, add_records
):
    fake_session.insert_errors.append(
        StatementExecutionException(message="606: WRITE_PROCESS_REJECT")
    )
    sink = start_sink(
        sink_factory(database="root.factory", model="tree", device="dev1")
    )
    add_records(sink, [{"value": {"temperature": 1.0}}])

    with pytest.raises(SinkBackpressureError):
        sink.flush()
