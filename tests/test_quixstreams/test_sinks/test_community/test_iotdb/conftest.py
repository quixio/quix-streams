from typing import Any

import pytest
from iotdb.utils.exception import StatementExecutionException

from quixstreams.sinks.community.iotdb import IoTDBSink


class FakeField:
    def __init__(self, value: Any):
        self._value = value

    def is_null(self) -> bool:
        return self._value is None

    def get_string_value(self) -> str:
        return "None" if self._value is None else str(self._value)


class FakeRowRecord:
    def __init__(self, values: list[Any], timestamp: int = 0):
        self._fields = [FakeField(value) for value in values]
        self._timestamp = timestamp

    def get_fields(self) -> list[FakeField]:
        return self._fields

    def get_timestamp(self) -> int:
        return self._timestamp


class FakeDataset:
    def __init__(self, column_names: list[str], rows: list[list[Any]]):
        self._column_names = list(column_names)
        self._rows = [list(row) for row in rows]
        self._index = 0
        self.closed = False

    def get_column_names(self) -> list[str]:
        return self._column_names

    def has_next(self) -> bool:
        return self._index < len(self._rows)

    def next(self) -> FakeRowRecord:
        row = self._rows[self._index]
        self._index += 1
        return FakeRowRecord(row)

    def close_operation_handle(self):
        self.closed = True


class FakeIoTDBSession:
    """In-memory native client session used by unit tests."""

    def __init__(self):
        self.queries: list[str] = []
        self.insertions: list[tuple[str, Any]] = []
        self.query_errors: dict[str, Exception] = {}
        self.query_results: dict[str, tuple[list[str], list[list[Any]]]] = {}
        self.insert_errors: list[Exception] = []
        self.timestamp_precision = "ms"
        self.closed = False
        self.table_columns = [
            ("time", "TIMESTAMP", "TIME"),
            ("device_id", "STRING", "TAG"),
            ("region", "STRING", "TAG"),
            ("model", "STRING", "ATTRIBUTE"),
            ("temperature", "FLOAT", "FIELD"),
            ("humidity", "DOUBLE", "FIELD"),
            ("status", "BOOLEAN", "FIELD"),
        ]
        self.devices: dict[str, bool] = {"root.factory.dev1": False}
        self.timeseries: dict[str, list[tuple[str, str]]] = {
            "root.factory.dev1": [
                ("temperature", "FLOAT"),
                ("humidity", "DOUBLE"),
            ]
        }

    def execute_query_statement(self, sql: str) -> FakeDataset:
        self.queries.append(sql)
        error = self.query_errors.get(sql)
        if error is not None:
            raise error
        override = self.query_results.get(sql)
        if override is not None:
            return FakeDataset(*override)

        if sql == "SHOW VARIABLES":
            return FakeDataset(
                ["Variable", "Value"],
                [["TimestampPrecision", self.timestamp_precision]],
            )
        if sql == "SHOW CURRENT_TIMESTAMP":
            fraction = {"ms": "123", "us": "123456", "ns": "123456789"}[
                self.timestamp_precision
            ]
            return FakeDataset(
                ["CurrentTimestamp"],
                [[f"2026-01-01T00:00:00.{fraction}+00:00"]],
            )
        if sql.startswith("DESC "):
            return FakeDataset(
                ["ColumnName", "DataType", "Category"],
                [list(column) for column in self.table_columns],
            )
        if sql.startswith("SHOW DEVICES"):
            return FakeDataset(
                ["Device", "IsAligned"],
                [
                    [device, "true" if aligned else "false"]
                    for device, aligned in self.devices.items()
                ],
            )
        if sql.startswith("SHOW TIMESERIES"):
            rows = [
                [f"{device}.{measurement}", data_type]
                for device, measurements in self.timeseries.items()
                for measurement, data_type in measurements
            ]
            return FakeDataset(["Timeseries", "DataType"], rows)
        raise AssertionError(f"Unexpected query: {sql}")

    def insert(self, tablet):
        self._record_insert("insert", tablet)

    def insert_tablet(self, tablet):
        self._record_insert("insert_tablet", tablet)

    def insert_aligned_tablet(self, tablet):
        self._record_insert("insert_aligned_tablet", tablet)

    def _record_insert(self, method: str, tablet):
        if self.insert_errors:
            raise self.insert_errors.pop(0)
        self.insertions.append((method, tablet))

    def open(self, enable_rpc_compression: bool = False):
        pass

    def close(self):
        self.closed = True


@pytest.fixture
def fake_session():
    return FakeIoTDBSession()


@pytest.fixture
def sink_factory():
    def factory(**kwargs) -> IoTDBSink:
        defaults = {
            "host": "iotdb",
            "port": 6667,
            "database": "factory",
            "username": "root",
            "password": "root",
        }
        defaults.update(kwargs)
        return IoTDBSink(**defaults)

    return factory


@pytest.fixture
def start_sink(fake_session):
    def inner(sink: IoTDBSink) -> IoTDBSink:
        sink._create_session = lambda: fake_session
        sink.setup()
        return sink

    return inner


@pytest.fixture
def add_records():
    def inner(sink: IoTDBSink, records: list[dict[str, Any]]) -> None:
        for index, record in enumerate(records):
            sink.add(
                value=record["value"],
                key=record.get("key"),
                timestamp=record.get("timestamp", 0),
                headers=(),
                topic=record.get("topic", "test-topic"),
                partition=record.get("partition", 0),
                offset=record.get("offset", index),
            )

    return inner


@pytest.fixture
def insert_statement_error():
    def make(message: str = "606: WRITE_PROCESS_REJECT"):
        return StatementExecutionException(message=message)

    return make
