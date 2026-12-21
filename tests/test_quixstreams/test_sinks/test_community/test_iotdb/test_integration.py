import uuid
from typing import Any, Optional

import httpx
import pytest
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

from quixstreams.sinks.community.iotdb import IoTDBSink

IOTDB_IMAGE = "apache/iotdb:2.0.12-standalone"
REST_PORT = 18080


def _start_iotdb(environment: Optional[dict[str, str]] = None):
    container = DockerContainer(IOTDB_IMAGE)
    container.with_exposed_ports(REST_PORT)
    container.with_env("enable_rest_service", "true")
    for key, value in (environment or {}).items():
        container.with_env(key, value)
    container.waiting_for(
        HttpWaitStrategy(REST_PORT, path="/ping").with_startup_timeout(120)
    )
    container.start()
    host = container.get_container_host_ip()
    port = container.get_exposed_port(REST_PORT)
    return container, f"http://{host}:{port}"


def _post(host: str, path: str, payload: dict[str, Any]) -> dict[str, Any]:
    with httpx.Client(auth=("root", "root"), timeout=30) as client:
        response = client.post(f"{host}{path}", json=payload)
    assert response.status_code == 200, response.text
    result = response.json()
    if "code" in result:
        assert result["code"] == 200, result
    return result


@pytest.fixture(scope="module")
def iotdb_host():
    container, host = _start_iotdb()
    try:
        yield host
    finally:
        container.stop()


@pytest.fixture(scope="module")
def iotdb_us_host():
    container, host = _start_iotdb({"timestamp_precision": "us"})
    try:
        yield host
    finally:
        container.stop()


def test_table_model_roundtrip(iotdb_host):
    database = f"it_table_{uuid.uuid4().hex[:8]}"
    _post(
        iotdb_host,
        "/rest/table/v1/nonQuery",
        {"sql": f"CREATE DATABASE {database}"},
    )
    _post(
        iotdb_host,
        "/rest/table/v1/nonQuery",
        {
            "database": database,
            "sql": (
                "CREATE TABLE sensor_data ("
                "device_id STRING TAG, region STRING TAG, "
                "model STRING ATTRIBUTE, temperature FLOAT FIELD, "
                "humidity DOUBLE FIELD, status BOOLEAN FIELD)"
            ),
        },
    )
    sink = IoTDBSink(
        host=iotdb_host,
        database=database,
        username="root",
        password="root",
        model="table",
        table="sensor_data",
    )
    sink.setup()
    sink.add(
        value={
            "device_id": 1,
            "region": "EU",
            "model": "M1",
            "temperature": 21.5,
            "humidity": 50.5,
            "status": True,
            "ignored": "value",
        },
        key=None,
        timestamp=1_739_702_535_000,
        headers=(),
        topic="test-topic",
        partition=0,
        offset=0,
    )
    sink.add(
        value={
            "device_id": "d2",
            "region": "EU",
            "temperature": 22.0,
            "status": False,
        },
        key=None,
        timestamp=1_739_702_536_000,
        headers=(),
        topic="test-topic",
        partition=0,
        offset=1,
    )
    sink.flush()

    result = _post(
        iotdb_host,
        "/rest/table/v1/query",
        {
            "database": database,
            "sql": "SELECT * FROM sensor_data ORDER BY time",
        },
    )
    rows = [dict(zip(result["column_names"], row)) for row in result["values"]]
    assert rows == [
        {
            "time": 1_739_702_535_000,
            "device_id": "1",
            "region": "EU",
            "model": "M1",
            "temperature": 21.5,
            "humidity": 50.5,
            "status": True,
        },
        {
            "time": 1_739_702_536_000,
            "device_id": "d2",
            "region": "EU",
            "model": None,
            "temperature": 22.0,
            "humidity": None,
            "status": False,
        },
    ]


def test_tree_model_roundtrip(iotdb_host):
    database = f"root.it_tree_{uuid.uuid4().hex[:8]}"
    _post(
        iotdb_host,
        "/rest/v1/nonQuery",
        {"sql": f"CREATE DATABASE {database}"},
    )
    _post(
        iotdb_host,
        "/rest/v1/nonQuery",
        {
            "sql": (
                f"CREATE TIMESERIES {database}.dev1.temperature "
                "WITH DATATYPE=FLOAT, ENCODING=PLAIN"
            )
        },
    )
    _post(
        iotdb_host,
        "/rest/v1/nonQuery",
        {
            "sql": (
                f"CREATE TIMESERIES {database}.dev1.humidity "
                "WITH DATATYPE=DOUBLE, ENCODING=PLAIN"
            )
        },
    )
    _post(
        iotdb_host,
        "/rest/v1/nonQuery",
        {
            "sql": (
                f"CREATE ALIGNED TIMESERIES {database}.dev2"
                "(temperature FLOAT, humidity DOUBLE)"
            )
        },
    )
    sink = IoTDBSink(
        host=iotdb_host,
        database=database,
        username="root",
        password="root",
        model="tree",
        device=lambda value: value["device_id"],
    )
    sink.setup()
    sink.add(
        value={
            "device_id": "dev1",
            "temperature": 21.5,
            "humidity": 50.5,
        },
        key=None,
        timestamp=1_739_702_535_000,
        headers=(),
        topic="test-topic",
        partition=0,
        offset=0,
    )
    sink.add(
        value={"device_id": "dev1", "temperature": 22.5},
        key=None,
        timestamp=1_739_702_536_000,
        headers=(),
        topic="test-topic",
        partition=0,
        offset=1,
    )
    sink.add(
        value={
            "device_id": "dev2",
            "temperature": 23.5,
            "humidity": 51.5,
        },
        key=None,
        timestamp=1_739_702_537_000,
        headers=(),
        topic="test-topic",
        partition=0,
        offset=2,
    )
    sink.flush()

    result_dev1 = _post(
        iotdb_host,
        "/rest/v1/query",
        {"sql": f"SELECT * FROM {database}.dev1 ORDER BY time"},
    )
    assert result_dev1["timestamps"] == [
        1_739_702_535_000,
        1_739_702_536_000,
    ]
    assert result_dev1["values"] == [[21.5, 22.5], [50.5, None]]

    result_dev2 = _post(
        iotdb_host,
        "/rest/v1/query",
        {"sql": f"SELECT * FROM {database}.dev2 ORDER BY time"},
    )
    assert result_dev2["timestamps"] == [1_739_702_537_000]
    assert result_dev2["values"] == [[23.5], [51.5]]


def test_table_model_us_precision(iotdb_us_host):
    database = f"it_us_{uuid.uuid4().hex[:8]}"
    _post(
        iotdb_us_host,
        "/rest/table/v1/nonQuery",
        {"sql": f"CREATE DATABASE {database}"},
    )
    _post(
        iotdb_us_host,
        "/rest/table/v1/nonQuery",
        {
            "database": database,
            "sql": (
                "CREATE TABLE sensor_data ("
                "device_id STRING TAG, temperature FLOAT FIELD)"
            ),
        },
    )
    sink = IoTDBSink(
        host=iotdb_us_host,
        database=database,
        username="root",
        password="root",
        model="table",
        table="sensor_data",
    )
    sink.setup()
    assert sink._server_precision == "us"
    sink.add(
        value={"device_id": "d1", "temperature": 21.5},
        key=None,
        timestamp=1_739_702_535_000,
        headers=(),
        topic="test-topic",
        partition=0,
        offset=0,
    )
    sink.flush()

    result = _post(
        iotdb_us_host,
        "/rest/table/v1/query",
        {"database": database, "sql": "SELECT * FROM sensor_data"},
    )
    assert result["values"] == [[1_739_702_535_000_000, "d1", 21.5]]
