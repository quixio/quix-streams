import uuid
from contextlib import contextmanager
from typing import Any, Iterator, Optional

import pytest
from iotdb.Session import Session
from iotdb.table_session import TableSession, TableSessionConfig
from iotdb.utils.IoTDBConstants import TSDataType
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from quixstreams.sinks.community.iotdb import IoTDBSink

IOTDB_IMAGE = "apache/iotdb:2.0.12-standalone"
RPC_PORT = 6667


def _start_iotdb(environment: Optional[dict[str, str]] = None):
    container = DockerContainer(IOTDB_IMAGE)
    container.with_exposed_ports(RPC_PORT)
    # Native RPC must listen on all interfaces so the mapped host port is reachable.
    container.with_env("dn_rpc_address", "0.0.0.0")  # noqa: S104
    for key, value in (environment or {}).items():
        container.with_env(key, value)
    container.waiting_for(
        LogMessageWaitStrategy("DataNode is set up successfully").with_startup_timeout(
            120
        )
    )
    container.start()
    return container


@pytest.fixture(scope="module")
def iotdb_endpoint():
    container = _start_iotdb()
    try:
        yield (
            container.get_container_host_ip(),
            int(container.get_exposed_port(RPC_PORT)),
        )
    finally:
        container.stop()


@pytest.fixture
def iotdb_us_endpoint():
    container = _start_iotdb({"timestamp_precision": "us"})
    try:
        yield (
            container.get_container_host_ip(),
            int(container.get_exposed_port(RPC_PORT)),
        )
    finally:
        container.stop()


@contextmanager
def _table_session(
    host: str, port: int, database: Optional[str] = None
) -> Iterator[TableSession]:
    session = TableSession(
        TableSessionConfig(
            node_urls=[f"{host}:{port}"],
            username="root",
            password="root",
            database=database,
        )
    )
    try:
        yield session
    finally:
        session.close()


@contextmanager
def _tree_session(host: str, port: int) -> Iterator[Session]:
    session = Session(host, port, "root", "root")
    session.open(False)
    try:
        yield session
    finally:
        session.close()


@contextmanager
def _started_sink(sink: IoTDBSink) -> Iterator[IoTDBSink]:
    sink.setup()
    try:
        yield sink
    finally:
        sink._close_session()


def _add_record(sink: IoTDBSink, value: dict[str, Any], timestamp: int, offset: int):
    sink.add(
        value=value,
        key=None,
        timestamp=timestamp,
        headers=(),
        topic="test-topic",
        partition=0,
        offset=offset,
    )


def _field_to_python(field) -> Any:
    if field.is_null():
        return None
    data_type = field.get_data_type()
    if data_type == TSDataType.BOOLEAN:
        return bool(field.get_bool_value())
    if data_type == TSDataType.INT32:
        return int(field.get_int_value())
    if data_type in (TSDataType.INT64, TSDataType.TIMESTAMP):
        return int(field.get_long_value())
    if data_type == TSDataType.FLOAT:
        return float(field.get_float_value())
    if data_type == TSDataType.DOUBLE:
        return float(field.get_double_value())
    if data_type in (TSDataType.TEXT, TSDataType.STRING):
        return field.get_string_value()
    if data_type == TSDataType.DATE:
        return field.get_object_value(data_type)
    if data_type == TSDataType.BLOB:
        return field.get_binary_value()
    return field.get_object_value(data_type)


def _read_table_rows(session: TableSession, sql: str) -> list[dict[str, Any]]:
    dataset = session.execute_query_statement(sql)
    try:
        column_names = list(dataset.get_column_names())
        rows = []
        while dataset.has_next():
            record = dataset.next()
            fields = record.get_fields()
            values = [_field_to_python(field) for field in fields]
            if len(values) + 1 == len(column_names):
                values = [record.get_timestamp(), *values]
            rows.append(dict(zip(column_names, values)))
        return rows
    finally:
        dataset.close_operation_handle()


def _read_tree_rows(session: Session, sql: str) -> list[dict[str, Any]]:
    dataset = session.execute_query_statement(sql)
    try:
        column_names = list(dataset.get_column_names())
        rows = []
        while dataset.has_next():
            record = dataset.next()
            fields = record.get_fields()
            values = [_field_to_python(field) for field in fields]
            if len(values) + 1 == len(column_names):
                names = column_names[1:]
            else:
                names = column_names
            row = dict(zip(names, values))
            row["Time"] = record.get_timestamp()
            rows.append(row)
        return rows
    finally:
        dataset.close_operation_handle()


def test_table_model_roundtrip(iotdb_endpoint):
    host, port = iotdb_endpoint
    database = f"it_table_{uuid.uuid4().hex[:8]}"
    with _table_session(host, port) as session:
        session.execute_non_query_statement(f"CREATE DATABASE {database}")
    with _table_session(host, port, database) as session:
        session.execute_non_query_statement(
            "CREATE TABLE sensor_data ("
            "device_id STRING TAG, region STRING TAG, "
            "model STRING ATTRIBUTE, temperature FLOAT FIELD, "
            "humidity DOUBLE FIELD, status BOOLEAN FIELD)"
        )

    sink = IoTDBSink(
        host=host,
        port=port,
        database=database,
        username="root",
        password="root",
        model="table",
        table="sensor_data",
    )
    with _started_sink(sink) as started:
        _add_record(
            started,
            {
                "device_id": 1,
                "region": "EU",
                "model": "M1",
                "temperature": 21.5,
                "humidity": 50.5,
                "status": True,
                "ignored": "value",
            },
            1_739_702_535_000,
            0,
        )
        _add_record(
            started,
            {
                "device_id": "d2",
                "region": "EU",
                "temperature": 22.0,
                "status": False,
            },
            1_739_702_536_000,
            1,
        )
        started.flush()

    with _table_session(host, port, database) as session:
        rows = _read_table_rows(session, "SELECT * FROM sensor_data ORDER BY time")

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


def test_tree_model_roundtrip(iotdb_endpoint):
    host, port = iotdb_endpoint
    database = f"root.it_tree_{uuid.uuid4().hex[:8]}"
    with _tree_session(host, port) as session:
        session.execute_non_query_statement(f"CREATE DATABASE {database}")
        session.execute_non_query_statement(
            f"CREATE TIMESERIES {database}.dev1.temperature "
            "WITH DATATYPE=FLOAT, ENCODING=PLAIN"
        )
        session.execute_non_query_statement(
            f"CREATE TIMESERIES {database}.dev1.humidity "
            "WITH DATATYPE=DOUBLE, ENCODING=PLAIN"
        )
        session.execute_non_query_statement(
            f"CREATE ALIGNED TIMESERIES {database}.dev2"
            "(temperature FLOAT, humidity DOUBLE)"
        )

    sink = IoTDBSink(
        host=host,
        port=port,
        database=database,
        username="root",
        password="root",
        model="tree",
        device=lambda value: value["device_id"],
    )
    with _started_sink(sink) as started:
        _add_record(
            started,
            {
                "device_id": "dev1",
                "temperature": 21.5,
                "humidity": 50.5,
            },
            1_739_702_535_000,
            0,
        )
        _add_record(
            started,
            {"device_id": "dev1", "temperature": 22.5},
            1_739_702_536_000,
            1,
        )
        _add_record(
            started,
            {
                "device_id": "dev2",
                "temperature": 23.5,
                "humidity": 51.5,
            },
            1_739_702_537_000,
            2,
        )
        started.flush()

    with _tree_session(host, port) as session:
        dev1_rows = _read_tree_rows(
            session,
            f"SELECT temperature, humidity FROM {database}.dev1 ORDER BY time",
        )
        dev2_rows = _read_tree_rows(
            session,
            f"SELECT temperature, humidity FROM {database}.dev2 ORDER BY time",
        )

    assert dev1_rows == [
        {
            "Time": 1_739_702_535_000,
            f"{database}.dev1.temperature": 21.5,
            f"{database}.dev1.humidity": 50.5,
        },
        {
            "Time": 1_739_702_536_000,
            f"{database}.dev1.temperature": 22.5,
            f"{database}.dev1.humidity": None,
        },
    ]
    assert dev2_rows == [
        {
            "Time": 1_739_702_537_000,
            f"{database}.dev2.temperature": 23.5,
            f"{database}.dev2.humidity": 51.5,
        }
    ]


def test_table_model_us_precision(iotdb_us_endpoint):
    host, port = iotdb_us_endpoint
    database = f"it_us_{uuid.uuid4().hex[:8]}"
    with _table_session(host, port) as session:
        session.execute_non_query_statement(f"CREATE DATABASE {database}")
    with _table_session(host, port, database) as session:
        session.execute_non_query_statement(
            "CREATE TABLE sensor_data ("
            "device_id STRING TAG, temperature FLOAT FIELD)"
        )

    sink = IoTDBSink(
        host=host,
        port=port,
        database=database,
        username="root",
        password="root",
        model="table",
        table="sensor_data",
    )
    with _started_sink(sink) as started:
        assert started._server_precision == "us"
        _add_record(
            started,
            {"device_id": "d1", "temperature": 21.5},
            1_739_702_535_000,
            0,
        )
        started.flush()

    with _table_session(host, port, database) as session:
        rows = _read_table_rows(session, "SELECT * FROM sensor_data ORDER BY time")

    assert rows == [
        {
            "time": 1_739_702_535_000_000,
            "device_id": "d1",
            "temperature": 21.5,
        }
    ]


def test_tree_model_special_names_roundtrip(iotdb_endpoint):
    host, port = iotdb_endpoint
    database = f"root.it_special_{uuid.uuid4().hex[:8]}"
    with _tree_session(host, port) as session:
        session.execute_non_query_statement(f"CREATE DATABASE {database}")
        session.execute_non_query_statement(
            f"CREATE TIMESERIES {database}.`d-3`.`a-b` "
            "WITH DATATYPE=DOUBLE, ENCODING=PLAIN"
        )
        session.execute_non_query_statement(
            f"CREATE TIMESERIES {database}.`d-3`.ok "
            "WITH DATATYPE=DOUBLE, ENCODING=PLAIN"
        )

    sink = IoTDBSink(
        host=host,
        port=port,
        database=database,
        username="root",
        password="root",
        model="tree",
        device="d-3",
    )
    with _started_sink(sink) as started:
        _add_record(
            started,
            {"a-b": 1.0, "ok": 2.0},
            1_739_702_535_000,
            0,
        )
        started.flush()

    with _tree_session(host, port) as session:
        rows = _read_tree_rows(session, f"SELECT * FROM {database}.`d-3` ORDER BY time")

    assert rows == [
        {
            "Time": 1_739_702_535_000,
            f"{database}.`d-3`.`a-b`": 1.0,
            f"{database}.`d-3`.ok": 2.0,
        }
    ]
