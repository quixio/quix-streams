import json
import time
from typing import Any, Optional
from unittest.mock import patch

import httpx
import pytest

from quixstreams.sinks.community.iotdb import IoTDBSink


class FakeIoTDB:
    """In-memory IoTDB REST API double used by unit tests."""

    def __init__(self):
        self.requests: list[tuple[str, dict[str, Any]]] = []
        self.query_requests: list[tuple[str, dict[str, Any]]] = []
        self.insert_requests: list[tuple[str, dict[str, Any]]] = []
        self.ping_response: Optional[httpx.Response] = None
        self.insert_responses: list[httpx.Response] = []
        self.query_responses: dict[tuple[str, str], httpx.Response] = {}
        self.timestamp_precision = "ms"
        self.now = int(time.time() * 1000)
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

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/ping":
            if self.ping_response is not None:
                return self.ping_response
            return httpx.Response(200, json={"code": 200, "message": "SUCCESS_STATUS"})

        payload = json.loads(request.content or b"{}")
        self.requests.append((request.url.path, payload))

        if request.url.path in ("/rest/table/v1/query", "/rest/v2/query"):
            return self._handle_query(request.url.path, payload)
        if request.url.path in (
            "/rest/table/v1/insertTablet",
            "/rest/v2/insertTablet",
        ):
            self.insert_requests.append((request.url.path, payload))
            if self.insert_responses:
                return self.insert_responses.pop(0)
            return httpx.Response(200, json={"code": 200, "message": "SUCCESS_STATUS"})
        raise AssertionError(f"Unexpected request: {request.method} {request.url}")

    def _handle_query(self, path: str, payload: dict[str, Any]) -> httpx.Response:
        sql = payload["sql"]
        self.query_requests.append((path, payload))
        override = self.query_responses.get((path, sql))
        if override is not None:
            return override

        if sql == "SHOW VERSION":
            return self._success_query(
                path,
                ["Version", "BuildInfo"],
                ["TEXT", "TEXT"],
                [["2.0.12", "test-build"]],
            )
        if sql == "SHOW VARIABLES":
            return self._success_query(
                path,
                ["Variable", "Value"],
                ["TEXT", "TEXT"],
                [["TimestampPrecision", self.timestamp_precision]],
            )
        if sql.startswith("DESC "):
            return self._success_query(
                path,
                ["ColumnName", "DataType", "Category"],
                ["TEXT", "TEXT", "TEXT"],
                [list(column) for column in self.table_columns],
            )
        if sql.startswith("SHOW DEVICES"):
            return self._success_query(
                path,
                ["Device", "IsAligned"],
                ["TEXT", "TEXT"],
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
            return self._success_query(
                path,
                ["Timeseries", "DataType"],
                ["TEXT", "TEXT"],
                rows,
            )
        if sql.startswith("SELECT now() FROM information_schema.databases"):
            return self._success_query(path, ["_col0"], ["INT64"], [[self.now]])
        raise AssertionError(f"Unexpected query: {sql}")

    @staticmethod
    def _success_query(
        path: str,
        columns: list[str],
        data_types: list[str],
        rows: list[list[Any]],
    ) -> httpx.Response:
        if path == "/rest/table/v1/query":
            return httpx.Response(
                200,
                json={
                    "column_names": columns,
                    "data_types": data_types,
                    "values": rows,
                },
            )
        values = (
            [[row[index] for row in rows] for index in range(len(columns))]
            if rows
            else []
        )
        return httpx.Response(
            200,
            json={
                "expressions": [],
                "column_names": columns,
                "data_types": data_types,
                "timestamps": [],
                "values": values,
            },
        )


@pytest.fixture
def server():
    return FakeIoTDB()


@pytest.fixture
def sink_factory(server):
    def factory(**kwargs) -> IoTDBSink:
        defaults = {
            "host": "http://iotdb:18080",
            "database": "factory",
            "username": "root",
            "password": "root",
        }
        defaults.update(kwargs)
        return IoTDBSink(**defaults)

    return factory


@pytest.fixture
def start_sink(server):
    def inner(sink: IoTDBSink) -> IoTDBSink:
        client = httpx.Client(transport=httpx.MockTransport(server.handle))
        with patch(
            "quixstreams.sinks.community.iotdb.sink.httpx.Client",
            return_value=client,
        ):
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
