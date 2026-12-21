import logging
import math
import re
import struct
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Callable, Literal, Optional, Union, get_args

import httpx

from quixstreams.exceptions import QuixException
from quixstreams.models import HeadersTuples
from quixstreams.sinks.base import (
    BatchingSink,
    ClientConnectFailureCallback,
    ClientConnectSuccessCallback,
    SinkBackpressureError,
    SinkBatch,
)

logger = logging.getLogger(__name__)

__all__ = ("IoTDBSink", "IoTDBSinkException")

Model = Literal["table", "tree"]
TimePrecision = Literal["s", "ms", "us", "ns"]
ServerTimePrecision = Literal["ms", "us", "ns"]

TargetSetter = Union[str, Callable[[Mapping[str, Any]], str]]
TimeSetter = Union[
    str, Callable[[Mapping[str, Any]], Optional[Union[int, str, datetime, date]]]
]

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_NS_PER_SECOND = 1_000_000_000
_UNITS_PER_SECOND = {"s": 1, "ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}
_INT32_MIN = -(2**31)
_INT32_MAX = 2**31 - 1
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1
_MIN_DATE_YEAR = 1000
_MAX_DATE_YEAR = 9999
_DEFAULT_RETRY_AFTER = 30.0
# INIT_AUTH_ERROR, WRONG_LOGIN_PASSWORD, NOT_LOGIN, USER_NOT_EXIST
_AUTH_ERROR_CODES = {800, 801, 802, 804}
# Transient IoTDB status codes that signal an overloaded server:
# STORAGE_ENGINE_NOT_READY, WRITE_PROCESS_REJECT, INTERNAL_REQUEST_TIME_OUT,
# NUM_REQUESTS_EXCEEDED, NUM_WRITE_REQUESTS_EXCEEDED, WRITE_SIZE_EXCEEDED
_BACKPRESSURE_CODES = {602, 606, 712, 1701, 1704, 1705}
_BACKPRESSURE_HTTP_STATUSES = {429, 503}
_TRANSIENT_HTTP_ERRORS = (
    httpx.TimeoutException,
    httpx.NetworkError,
    httpx.RemoteProtocolError,
)
_SIMPLE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class IoTDBSinkException(QuixException):
    """Raised when IoTDB rejects a request or returns an unexpected response."""

    def __init__(
        self,
        message: str,
        *,
        code: Optional[int] = None,
        status_code: Optional[int] = None,
    ):
        super().__init__(message)
        self.code = code
        self.status_code = status_code


@dataclass(frozen=True)
class _Column:
    name: str
    data_type: str
    category: str
    # Name as it must be sent to IoTDB (quoted tree-model measurement names)
    wire_name: str = ""

    @property
    def request_name(self) -> str:
        return self.wire_name or self.name


@dataclass(frozen=True)
class _Record:
    value: Mapping[str, Any]
    timestamp: int
    location: str


@dataclass(frozen=True)
class _TableSchema:
    columns: tuple[_Column, ...]
    columns_by_lower_name: dict[str, _Column]


@dataclass(frozen=True)
class _DeviceSchema:
    device: str
    columns: tuple[_Column, ...]
    columns_by_name: dict[str, _Column]
    is_aligned: bool


@dataclass(frozen=True)
class _QueryResult:
    column_names: tuple[str, ...]
    rows: tuple[tuple[Any, ...], ...]


class IoTDBSink(BatchingSink):
    def __init__(
        self,
        host: str,
        database: str,
        username: str,
        password: str,
        model: Model = "table",
        table: Optional[TargetSetter] = None,
        device: Optional[TargetSetter] = None,
        time_setter: Optional[TimeSetter] = None,
        time_precision: TimePrecision = "ms",
        server_time_precision: Optional[ServerTimePrecision] = None,
        batch_size: int = 1000,
        request_timeout_ms: int = 10_000,
        verify_ssl: bool = True,
        on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
        on_client_connect_failure: Optional[ClientConnectFailureCallback] = None,
    ):
        """
        A connector to sink processed data to Apache IoTDB.

        It batches processed records in memory per topic partition and writes
        them to IoTDB at the checkpoint using the IoTDB REST API. Both the table
        model and the tree model are supported.

        The database and the target tables or timeseries must already exist.
        The sink reads their schema from IoTDB before writing and matches record
        fields to columns or measurements by name. The Kafka message timestamp is
        used by default; pass `time_setter` to use a value from the record instead.

        >***NOTE***: IoTDBSink can accept only dictionaries.
        > If the record values are not dicts, you need to convert them to dicts before
        > sinking.

        :param host: IoTDB REST service address in the format
            "http[s]://<host>[:<port>]" (for example, "http://localhost:18080").
        :param database: For the table model, the database name (for example,
            "factory"). For the tree model, the database path (for example,
            "root.factory").
        :param username: IoTDB username.
        :param password: IoTDB password.
        :param model: IoTDB data model to write to, either "table" or "tree".
            Default - "table".
        :param table: Table name for the table model, as a string or a callable
            receiving the current message value and returning a string.
            Required when `model="table"`.
        :param device: Device path for the tree model, relative to `database`, as
            a string or a callable receiving the current message value and
            returning a string. Required when `model="tree"`.
        :param time_setter: An optional field name or callable to use as the
            record timestamp. The callable receives the current message value and
            returns an integer, an ISO 8601 string, a `datetime`, a `date`, or
            `None` to use the Kafka timestamp. Integer values are interpreted with
            `time_precision`. Default - `None` (Kafka timestamp).
        :param time_precision: Precision of integer timestamps returned by
            `time_setter`. Possible values: "s", "ms", "us", "ns".
            Default - "ms".
        :param server_time_precision: Optional IoTDB server timestamp precision
            ("ms", "us", or "ns"). If omitted, the sink reads it from IoTDB.
            Pass it explicitly for restricted accounts or tree-model servers where
            the `SYSTEM` privilege is unavailable.
        :param batch_size: How many records to send in one insert request. It
            only affects the size of one request, not the number of records
            flushed on each checkpoint. Default - 1000.
        :param request_timeout_ms: An HTTP request timeout in milliseconds.
            Default - 10000.
        :param verify_ssl: If `True`, verifies the SSL certificate.
            Default - `True`.
        :param on_client_connect_success: An optional callback made after successful
            client authentication, primarily for additional logging.
        :param on_client_connect_failure: An optional callback made after failed
            client authentication (which should raise an Exception).
            Callback should accept the raised Exception as an argument.
            Callback must resolve (or propagate/re-raise) the Exception.
        """
        super().__init__(
            on_client_connect_success=on_client_connect_success,
            on_client_connect_failure=on_client_connect_failure,
        )
        if model not in (models := get_args(Model)):
            raise ValueError(
                f"Invalid 'model' argument {model!r}; valid options: {models}"
            )
        if time_precision not in (precisions := get_args(TimePrecision)):
            raise ValueError(
                f"Invalid 'time_precision' argument {time_precision!r}; "
                f"valid options: {precisions}"
            )
        if server_time_precision is not None and server_time_precision not in (
            server_precisions := get_args(ServerTimePrecision)
        ):
            raise ValueError(
                f"Invalid 'server_time_precision' argument "
                f"{server_time_precision!r}; valid options: {server_precisions}"
            )
        if not host:
            raise ValueError("'host' must not be empty")
        if not database:
            raise ValueError("'database' must not be empty")
        if batch_size < 1:
            raise ValueError("'batch_size' must be at least 1")
        if request_timeout_ms <= 0:
            raise ValueError("'request_timeout_ms' must be positive")

        if model == "table":
            if table is None:
                raise ValueError("'table' is required when 'model' is 'table'")
            if device is not None:
                raise ValueError("'device' can only be used when 'model' is 'tree'")
            target = table
        else:
            if device is None:
                raise ValueError("'device' is required when 'model' is 'tree'")
            if table is not None:
                raise ValueError("'table' can only be used when 'model' is 'table'")
            target = device

        self._model: Model = model
        self._host = host.rstrip("/")
        self._database = database
        self._username = username
        self._password = password
        self._target_setter = _target_callable(target)
        self._time_setter = _time_callable(time_setter)
        self._time_precision = time_precision
        self._configured_server_precision: Optional[ServerTimePrecision] = (
            server_time_precision
        )
        self._server_precision: Optional[str] = server_time_precision
        self._batch_size = batch_size
        self._request_timeout_ms = request_timeout_ms
        self._verify_ssl = verify_ssl
        self._client: Optional[httpx.Client] = None
        self._table_schemas: dict[str, _TableSchema] = {}
        self._device_schemas: dict[str, _DeviceSchema] = {}

    def setup(self):
        self._table_schemas.clear()
        self._device_schemas.clear()
        self._client = httpx.Client(
            auth=(self._username, self._password),
            timeout=self._request_timeout_ms / 1_000,
            verify=self._verify_ssl,
        )
        self._ping()
        if self._configured_server_precision is None:
            self._server_precision = self._detect_server_precision()
        else:
            self._server_precision = self._configured_server_precision
            self._verify_auth()

    def add(
        self,
        value: Any,
        key: Any,
        timestamp: int,
        headers: HeadersTuples,
        topic: str,
        partition: int,
        offset: int,
    ):
        if not isinstance(value, Mapping):
            raise TypeError(
                f'Sink "{self.__class__.__name__}" supports only dictionaries,'
                f" got {type(value)}"
            )
        return super().add(
            value=value,
            key=key,
            timestamp=timestamp,
            headers=headers,
            topic=topic,
            partition=partition,
            offset=offset,
        )

    def write(self, batch: SinkBatch):
        if batch.size == 0:
            return

        grouped: dict[str, list[_Record]] = {}
        for item in batch:
            location = (
                f"topic={batch.topic!r} partition={batch.partition} "
                f"offset={item.offset}"
            )
            with _record_context(location):
                target = self._target_name(item.value)
                timestamp = self._timestamp(item.value, item.timestamp)
            grouped.setdefault(target, []).append(
                _Record(value=item.value, timestamp=timestamp, location=location)
            )

        # Validate and convert the whole batch before sending anything, so an
        # invalid record fails the checkpoint before any data is written.
        if self._model == "table":
            table_tablets = [
                (table, tablet)
                for table, records in grouped.items()
                for tablet in self._prepare_table_tablets(table, records)
            ]
            for table, tablet in table_tablets:
                self._send_table_tablet(table, tablet)
        else:
            tree_tablets = [
                (device, tablet)
                for device, records in grouped.items()
                for tablet in self._prepare_tree_tablets(device, records)
            ]
            for device, tablet in tree_tablets:
                self._send_tree_tablet(device, tablet)

    def _prepare_table_tablets(
        self, table: str, records: list[_Record]
    ) -> list[list[tuple[int, dict[str, Any]]]]:
        schema = self._get_table_schema(table)
        # Rows are split by the set of ATTRIBUTE columns they carry, so a row never
        # sends a null for an ATTRIBUTE it does not set. Null ATTRIBUTE values
        # would otherwise overwrite stored attributes on some IoTDB versions.
        groups: dict[frozenset[str], list[tuple[int, dict[str, Any]]]] = {}
        for record in records:
            with _record_context(record.location):
                row = self._match_table_values(table, record.value, schema)
            attributes = frozenset(
                name
                for name in row
                if schema.columns_by_lower_name[name.lower()].category == "ATTRIBUTE"
            )
            groups.setdefault(attributes, []).append((record.timestamp, row))
        return [
            rows[start : start + self._batch_size]
            for rows in groups.values()
            for start in range(0, len(rows), self._batch_size)
        ]

    def _prepare_tree_tablets(
        self, device: str, records: list[_Record]
    ) -> list[list[tuple[int, dict[str, Any]]]]:
        schema = self._get_device_schema(device)
        rows = []
        for record in records:
            with _record_context(record.location):
                matched = self._match_tree_values(device, record.value, schema)
            rows.append((record.timestamp, matched))
        return [
            rows[start : start + self._batch_size]
            for start in range(0, len(rows), self._batch_size)
        ]

    def _send_table_tablet(self, table: str, rows: list[tuple[int, dict[str, Any]]]):
        schema = self._get_table_schema(table)
        present_columns = set().union(*(row.keys() for _, row in rows))
        columns = [
            column for column in schema.columns if column.name in present_columns
        ]
        timestamps = [timestamp for timestamp, _ in rows]
        values = [[row.get(column.name) for column in columns] for _, row in rows]
        payload = {
            "database": self._database,
            "table": table,
            "column_names": [column.name for column in columns],
            "column_categories": [column.category for column in columns],
            "data_types": [column.data_type for column in columns],
            "timestamps": timestamps,
            "values": values,
        }
        started = time.monotonic()
        try:
            response = self._post(
                "/rest/table/v1/insertTablet", payload, allow_backpressure=True
            )
            self._parse_response(response, allow_backpressure=True)
        except IoTDBSinkException:
            self._table_schemas.pop(table.lower(), None)
            raise
        elapsed = round(time.monotonic() - started, 2)
        logger.info(
            "Sent %d records to IoTDB table %r; "
            "min_timestamp=%s max_timestamp=%s time_elapsed=%ss",
            len(rows),
            table,
            min(timestamps),
            max(timestamps),
            elapsed,
        )

    def _send_tree_tablet(self, device: str, rows: list[tuple[int, dict[str, Any]]]):
        schema = self._get_device_schema(device)
        present_columns = set().union(*(row.keys() for _, row in rows))
        columns = [
            column for column in schema.columns if column.name in present_columns
        ]
        timestamps = [timestamp for timestamp, _ in rows]
        values = [[row.get(column.name) for _, row in rows] for column in columns]
        payload = {
            "device": device,
            "measurements": [column.request_name for column in columns],
            "data_types": [column.data_type for column in columns],
            "timestamps": timestamps,
            "values": values,
            "is_aligned": schema.is_aligned,
        }
        started = time.monotonic()
        try:
            response = self._post(
                "/rest/v2/insertTablet", payload, allow_backpressure=True
            )
            self._parse_response(response, allow_backpressure=True)
        except IoTDBSinkException:
            self._device_schemas.pop(device, None)
            raise
        elapsed = round(time.monotonic() - started, 2)
        logger.info(
            "Sent %d records to IoTDB device %r; "
            "min_timestamp=%s max_timestamp=%s time_elapsed=%ss",
            len(rows),
            device,
            min(timestamps),
            max(timestamps),
            elapsed,
        )

    def _timestamp(self, value: Mapping[str, Any], kafka_timestamp: int) -> int:
        raw_timestamp = self._time_setter(value)
        if raw_timestamp is None:
            nanoseconds = _to_nanoseconds(kafka_timestamp, "ms")
        else:
            nanoseconds = _to_nanoseconds(raw_timestamp, self._time_precision)
        return _to_server_timestamp(nanoseconds, self._require_server_precision())

    def _require_server_precision(self) -> str:
        if self._server_precision is None:
            raise RuntimeError(
                "IoTDBSink is not initialized; call setup() before writing"
            )
        return self._server_precision

    def _target_name(self, value: Mapping[str, Any]) -> str:
        target = self._target_setter(value)
        if not isinstance(target, str) or not target:
            raise ValueError(
                f"The {self._model} name must be a non-empty string, got {target!r}"
            )
        if self._model == "tree":
            database = _split_tree_path(self._database.rstrip("."))
            device = _split_tree_path(target.strip("."))
            if not device:
                raise ValueError("The device path must contain at least one segment")
            return _format_tree_path(database + device)
        return target

    def _match_table_values(
        self, table: str, value: Mapping[str, Any], schema: _TableSchema
    ) -> dict[str, Any]:
        matched: dict[str, Any] = {}
        seen_keys: dict[str, Any] = {}
        has_field = False
        for key, raw_value in value.items():
            key_lower = str(key).lower()
            column = schema.columns_by_lower_name.get(key_lower)
            if column is None:
                continue
            if key_lower in seen_keys:
                raise ValueError(
                    f"Record for IoTDB table {table!r} contains multiple keys "
                    f"matching column {column.name!r}: "
                    f"{seen_keys[key_lower]!r} and {key!r}"
                )
            seen_keys[key_lower] = key
            if column.category == "FIELD":
                has_field = True
            elif column.category == "ATTRIBUTE" and raw_value is None:
                # A None ATTRIBUTE value keeps the stored attribute unchanged.
                continue
            matched[column.name] = self._convert_value(raw_value, column)
        if not seen_keys:
            raise ValueError(
                f"No fields from the record match columns of IoTDB table {table!r}"
            )
        if not has_field:
            field_names = [
                column.name for column in schema.columns if column.category == "FIELD"
            ]
            raise ValueError(
                f"Record for IoTDB table {table!r} does not contain any FIELD "
                f"column; at least one of {field_names} is required"
            )
        return matched

    def _match_tree_values(
        self, device: str, value: Mapping[str, Any], schema: _DeviceSchema
    ) -> dict[str, Any]:
        matched: dict[str, Any] = {}
        for key, raw_value in value.items():
            column = schema.columns_by_name.get(key)
            if column is None:
                continue
            matched[column.name] = self._convert_value(raw_value, column)
        if not matched:
            raise ValueError(
                f"No measurements from the record match IoTDB device {device!r}; "
                f"device measurements: {[column.name for column in schema.columns]}"
            )
        return matched

    def _convert_value(self, value: Any, column: _Column) -> Any:
        if value is None:
            return None
        category = column.category.upper()
        if category in {"TAG", "ATTRIBUTE"}:
            if isinstance(value, (str, int, float, bool)):
                return str(value)
            raise TypeError(
                f"Value for {category} column {column.name!r} must be a scalar, "
                f"got {type(value)}"
            )
        data_type = column.data_type.upper()
        if data_type in {"STRING", "TEXT"}:
            if not isinstance(value, str):
                raise TypeError(
                    f"Value for {data_type} column {column.name!r} must be a string, "
                    f"got {type(value)}"
                )
            return value
        if data_type == "BOOLEAN":
            if not isinstance(value, bool):
                raise TypeError(
                    f"Value for column {column.name!r} must be a boolean, "
                    f"got {type(value)}"
                )
            return value
        if data_type in {"INT32", "INT64"}:
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(
                    f"Value for {data_type} column {column.name!r} must be an "
                    f"integer, got {type(value)}"
                )
            low, high = (
                (_INT32_MIN, _INT32_MAX)
                if data_type == "INT32"
                else (_INT64_MIN, _INT64_MAX)
            )
            if not low <= value <= high:
                raise ValueError(
                    f"Value {value} is out of range for {data_type} column "
                    f"{column.name!r}"
                )
            return value
        if data_type in {"FLOAT", "DOUBLE"}:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise TypeError(
                    f"Value for {data_type} column {column.name!r} must be a number, "
                    f"got {type(value)}"
                )
            try:
                float_value = float(value)
            except OverflowError as exc:
                raise ValueError(
                    f"Value {value} is out of range for {data_type} column "
                    f"{column.name!r}"
                ) from exc
            if not math.isfinite(float_value):
                raise ValueError(
                    f"Value for {data_type} column {column.name!r} must be finite, "
                    f"got {value!r}"
                )
            if data_type == "FLOAT" and not _fits_float32(float_value):
                raise ValueError(
                    f"Value {value} is out of range for FLOAT column "
                    f"{column.name!r}"
                )
            return float_value
        if data_type == "TIMESTAMP":
            if isinstance(value, int) and not isinstance(value, bool):
                if not _INT64_MIN <= value <= _INT64_MAX:
                    raise ValueError(
                        f"Value {value} is out of range for TIMESTAMP column "
                        f"{column.name!r}"
                    )
                return value
            return self._datish_to_server_timestamp(value, column.name)
        if data_type == "DATE":
            return _to_iotdb_date(value, column.name)
        if data_type == "BLOB":
            if isinstance(value, (bytes, bytearray)):
                raise TypeError(
                    f"Value for BLOB column {column.name!r} must be JSON "
                    f"serializable; got {type(value)}"
                )
            return value
        return value

    def _datish_to_server_timestamp(self, value: Any, column_name: str) -> int:
        try:
            parsed = _parse_datetime(value)
        except (TypeError, ValueError) as exc:
            raise type(exc)(
                f"Invalid TIMESTAMP value for column {column_name!r}: {exc}"
            ) from exc
        nanoseconds = _datetime_to_ns(parsed)
        return _to_server_timestamp(nanoseconds, self._require_server_precision())

    def _get_table_schema(self, table: str) -> _TableSchema:
        cache_key = table.lower()
        schema = self._table_schemas.get(cache_key)
        if schema is not None:
            return schema
        result = self._query_table(
            f"DESC {_quote_identifier(table)}", allow_backpressure=True
        )
        name_index = _find_column(result, "ColumnName")
        type_index = _find_column(result, "DataType")
        category_index = _find_column(result, "Category")
        columns = []
        for row in result.rows:
            category = str(row[category_index]).upper()
            if category == "TIME":
                continue
            columns.append(
                _Column(
                    name=str(row[name_index]),
                    data_type=str(row[type_index]).upper(),
                    category=category,
                )
            )
        if not columns:
            raise IoTDBSinkException(
                f"IoTDB table {table!r} does not have any writable columns"
            )
        schema = _TableSchema(
            columns=tuple(columns),
            columns_by_lower_name={column.name.lower(): column for column in columns},
        )
        self._table_schemas[cache_key] = schema
        return schema

    def _get_device_schema(self, device: str) -> _DeviceSchema:
        schema = self._device_schemas.get(device)
        if schema is not None:
            return schema
        # `device` is already normalized with _format_tree_path()
        devices = self._query_tree(f"SHOW DEVICES {device}", allow_backpressure=True)
        device_index = _find_column(devices, "Device")
        aligned_index = _find_column(devices, "IsAligned")
        is_aligned: Optional[bool] = None
        for row in devices.rows:
            if _normalize_tree_path(str(row[device_index])) == device:
                is_aligned = _to_bool(row[aligned_index])
                break
        if is_aligned is None:
            raise IoTDBSinkException(f"IoTDB device {device!r} does not exist")
        series = self._query_tree(
            f"SHOW TIMESERIES {device}.*", allow_backpressure=True
        )
        timeseries_index = _find_column(series, "Timeseries")
        type_index = _find_column(series, "DataType")
        device_segments = _split_tree_path(device)
        columns = []
        for row in series.rows:
            try:
                segments = _split_tree_path(str(row[timeseries_index]))
            except ValueError:
                continue
            if (
                len(segments) != len(device_segments) + 1
                or segments[:-1] != device_segments
            ):
                continue
            measurement = segments[-1]
            columns.append(
                _Column(
                    name=measurement,
                    data_type=str(row[type_index]).upper(),
                    category="FIELD",
                    wire_name=_quote_tree_node(measurement),
                )
            )
        if not columns:
            raise IoTDBSinkException(
                f"IoTDB device {device!r} does not have any timeseries to write"
            )
        schema = _DeviceSchema(
            device=device,
            columns=tuple(columns),
            columns_by_name={column.name: column for column in columns},
            is_aligned=is_aligned,
        )
        self._device_schemas[device] = schema
        return schema

    def _ping(self):
        if self._client is None:
            raise RuntimeError(
                "IoTDBSink is not initialized; call setup() before writing"
            )
        try:
            response = self._client.get(f"{self._host}/ping")
        except httpx.HTTPError as exc:
            raise IoTDBSinkException(
                f"Failed to connect to IoTDB at {self._host}: {exc}"
            ) from exc
        if response.status_code != 200:
            raise IoTDBSinkException(
                f"IoTDB REST service at {self._host} is unavailable: "
                f"HTTP {response.status_code} {_response_error_detail(response)}",
                status_code=response.status_code,
            )

    def _verify_auth(self):
        if self._model == "table":
            self._query_table("SHOW VERSION")
        else:
            self._query_tree("SHOW VERSION")

    def _detect_server_precision(self) -> str:
        try:
            precision = self._read_precision_from_variables()
        except IoTDBSinkException as exc:
            if _is_auth_error(exc):
                raise
            if self._model == "tree":
                raise IoTDBSinkException(
                    "Unable to determine the IoTDB server timestamp precision. "
                    "The `SHOW VARIABLES` query can require the SYSTEM privilege; "
                    "pass the `server_time_precision` argument explicitly "
                    "('ms', 'us', or 'ns')."
                ) from exc
            logger.debug(
                "Failed to read IoTDB timestamp precision from SHOW VARIABLES; "
                "falling back to now(): %s",
                exc,
            )
        else:
            if precision is not None:
                return precision
            if self._model == "tree":
                raise IoTDBSinkException(
                    "Unable to determine the IoTDB server timestamp precision. "
                    "Pass the `server_time_precision` argument explicitly "
                    "('ms', 'us', or 'ns')."
                )
        result = self._query_table(
            "SELECT now() FROM information_schema.databases LIMIT 1"
        )
        if not result.rows:
            raise IoTDBSinkException(
                "Unable to determine the IoTDB server timestamp precision from "
                "now(); pass the `server_time_precision` argument explicitly "
                "('ms', 'us', or 'ns')."
            )
        precision = _infer_precision_from_timestamp(result.rows[0][0])
        logger.debug("Detected IoTDB server timestamp precision: %s", precision)
        return precision

    def _read_precision_from_variables(self) -> Optional[str]:
        if self._model == "table":
            result = self._query_table("SHOW VARIABLES")
        else:
            result = self._query_tree("SHOW VARIABLES")
        variable_index = _find_column(result, "Variable")
        value_index = _find_column(result, "Value")
        for row in result.rows:
            if str(row[variable_index]).lower() == "timestampprecision":
                precision = str(row[value_index]).lower()
                if precision not in get_args(ServerTimePrecision):
                    raise IoTDBSinkException(
                        f"Unsupported IoTDB timestamp precision: {precision!r}"
                    )
                return precision
        return None

    def _query_table(
        self, sql: str, *, allow_backpressure: bool = False
    ) -> _QueryResult:
        data = self._parse_response(
            self._post(
                "/rest/table/v1/query",
                {"database": self._database, "sql": sql},
                allow_backpressure=allow_backpressure,
            ),
            allow_backpressure=allow_backpressure,
        )
        raw_columns = data.get("column_names") or []
        raw_rows = data.get("values") or []
        if not isinstance(raw_columns, list) or not isinstance(raw_rows, list):
            raise IoTDBSinkException("Malformed IoTDB table query response")
        try:
            rows = tuple(tuple(row) for row in raw_rows)
        except TypeError as exc:
            raise IoTDBSinkException("Malformed IoTDB table query response") from exc
        return _QueryResult(
            column_names=tuple(str(column) for column in raw_columns),
            rows=rows,
        )

    def _query_tree(
        self, sql: str, *, allow_backpressure: bool = False
    ) -> _QueryResult:
        data = self._parse_response(
            self._post(
                "/rest/v2/query",
                {"sql": sql},
                allow_backpressure=allow_backpressure,
            ),
            allow_backpressure=allow_backpressure,
        )
        raw_columns = data.get("column_names") or data.get("expressions") or []
        raw_values = data.get("values") or []
        if not isinstance(raw_columns, list) or not isinstance(raw_values, list):
            raise IoTDBSinkException("Malformed IoTDB tree query response")
        if raw_values:
            if any(not isinstance(column, list) for column in raw_values):
                raise IoTDBSinkException("Malformed IoTDB tree query response")
            lengths = {len(column) for column in raw_values}
            if len(lengths) != 1:
                raise IoTDBSinkException("Malformed IoTDB tree query response")
            row_count = lengths.pop()
            rows = tuple(
                tuple(column[index] for column in raw_values)
                for index in range(row_count)
            )
        else:
            rows = ()
        return _QueryResult(
            column_names=tuple(str(column) for column in raw_columns),
            rows=rows,
        )

    def _post(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        allow_backpressure: bool = False,
    ) -> httpx.Response:
        if self._client is None:
            raise RuntimeError(
                "IoTDBSink is not initialized; call setup() before writing"
            )
        try:
            return self._client.post(f"{self._host}{path}", json=payload)
        except _TRANSIENT_HTTP_ERRORS as exc:
            if allow_backpressure:
                logger.warning(
                    "Transient error while sending data to IoTDB at %s%s: %r; "
                    "pausing the partitions for %s seconds",
                    self._host,
                    path,
                    exc,
                    _DEFAULT_RETRY_AFTER,
                )
                raise SinkBackpressureError(retry_after=_DEFAULT_RETRY_AFTER) from exc
            raise IoTDBSinkException(
                f"Failed to send data to IoTDB at {self._host}{path}: {exc}"
            ) from exc
        except httpx.HTTPError as exc:
            raise IoTDBSinkException(
                f"Failed to send data to IoTDB at {self._host}{path}: {exc}"
            ) from exc

    def _parse_response(
        self, response: httpx.Response, *, allow_backpressure: bool = False
    ) -> dict[str, Any]:
        if allow_backpressure:
            self._raise_on_overload(response)
        if response.status_code != 200:
            raise IoTDBSinkException(
                f"IoTDB request failed with HTTP {response.status_code}: "
                f"{_response_error_detail(response)}",
                status_code=response.status_code,
            )
        try:
            data = response.json()
        except ValueError as exc:
            raise IoTDBSinkException(
                f"IoTDB returned a non-JSON response: {response.text[:500]}"
            ) from exc
        if not isinstance(data, dict):
            raise IoTDBSinkException(f"IoTDB returned an unexpected response: {data!r}")
        code = data.get("code")
        if code is not None and code != 200:
            raise IoTDBSinkException(
                f"IoTDB request failed with code {code}: "
                f"{data.get('message') or data.get('desc') or 'Unknown error'}",
                code=code,
                status_code=response.status_code,
            )
        return data

    @staticmethod
    def _raise_on_overload(response: httpx.Response):
        retry_after = _parse_retry_after(response.headers.get("Retry-After"))
        if response.status_code in _BACKPRESSURE_HTTP_STATUSES:
            logger.warning(
                "IoTDB responded with HTTP %s; pausing the partitions for %s seconds",
                response.status_code,
                retry_after,
            )
            raise SinkBackpressureError(retry_after=retry_after)
        try:
            data = response.json()
        except ValueError:
            return
        if not isinstance(data, dict):
            return
        code = data.get("code")
        if code in _BACKPRESSURE_CODES:
            logger.warning(
                "IoTDB is overloaded (code %s: %s); pausing the partitions for %s "
                "seconds",
                code,
                data.get("message") or data.get("desc"),
                retry_after,
            )
            raise SinkBackpressureError(retry_after=retry_after)


@contextmanager
def _record_context(location: str) -> Iterator[None]:
    """Add the Kafka position of the failing record to validation errors."""
    try:
        yield
    except (TypeError, ValueError) as exc:
        message = str(exc.args[0]) if exc.args else str(exc)
        if exc.args and isinstance(exc.args[0], str) and location not in message:
            exc.args = (f"{message} (record at {location})", *exc.args[1:])
        raise


def _find_column(result: _QueryResult, name: str) -> int:
    for index, column in enumerate(result.column_names):
        if column.lower() == name.lower():
            return index
    raise IoTDBSinkException(
        f"IoTDB response does not contain the {name!r} column; "
        f"columns: {list(result.column_names)}"
    )


def _target_callable(setter: TargetSetter) -> Callable[[Mapping[str, Any]], str]:
    if callable(setter):
        return setter
    return lambda value: setter


def _time_callable(
    setter: Optional[TimeSetter],
) -> Callable[[Mapping[str, Any]], Any]:
    if callable(setter):
        return setter
    if isinstance(setter, str):
        return lambda value: value[setter]
    return lambda value: None


def _quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _split_tree_path(path: str) -> list[str]:
    """
    Split a tree-model path into unquoted node names.

    Segments wrapped in backticks are unquoted (a doubled backtick inside them is
    an escaped backtick), so dots inside quoted segments are kept.
    """
    segments: list[str] = []
    index = 0
    length = len(path)
    while index < length:
        if path[index] == "`":
            chars = []
            index += 1
            while True:
                if index >= length:
                    raise ValueError(f"Unterminated backtick in tree path {path!r}")
                char = path[index]
                if char == "`":
                    if index + 1 < length and path[index + 1] == "`":
                        chars.append("`")
                        index += 2
                        continue
                    index += 1
                    break
                chars.append(char)
                index += 1
            segments.append("".join(chars))
            if index < length:
                if path[index] != ".":
                    raise ValueError(f"Invalid tree path {path!r}")
                index += 1
                if index == length:
                    raise ValueError(f"Invalid tree path {path!r}")
        else:
            end = path.find(".", index)
            if end == -1:
                end = length
            segment = path[index:end]
            if not segment or "`" in segment:
                raise ValueError(f"Invalid tree path {path!r}")
            segments.append(segment)
            index = end + 1
            if end < length and index == length:
                raise ValueError(f"Invalid tree path {path!r}")
    return segments


def _quote_tree_node(name: str) -> str:
    if name == "root" or _SIMPLE_IDENTIFIER.match(name):
        return name
    return "`" + name.replace("`", "``") + "`"


def _format_tree_path(segments: list[str]) -> str:
    return ".".join(_quote_tree_node(segment) for segment in segments)


def _normalize_tree_path(path: str) -> str:
    try:
        return _format_tree_path(_split_tree_path(path))
    except ValueError:
        return path


def _fits_float32(value: float) -> bool:
    try:
        struct.pack("<f", value)
    except OverflowError:
        return False
    return True


def _parse_datetime(value: Union[datetime, date, str]) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime(value.year, value.month, value.day)
    else:
        text = value.strip()
        if text.endswith(("Z", "z")):
            text = f"{text[:-1]}+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ValueError(
                f"Invalid timestamp value {value!r}; expected an ISO 8601 timestamp"
            ) from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _datetime_to_ns(value: datetime) -> int:
    delta = value - _EPOCH
    return (
        delta.days * 86_400 + delta.seconds
    ) * _NS_PER_SECOND + delta.microseconds * 1_000


def _to_nanoseconds(value: Any, input_precision: str = "ms") -> int:
    if isinstance(value, bool):
        raise TypeError(f"Unsupported timestamp value: {value!r}")
    if isinstance(value, int):
        return value * (_NS_PER_SECOND // _UNITS_PER_SECOND[input_precision])
    if isinstance(value, (datetime, date, str)):
        return _datetime_to_ns(_parse_datetime(value))
    raise TypeError(
        f"Unsupported timestamp value {value!r}; expected an integer, datetime, "
        "or ISO 8601 string"
    )


def _to_server_timestamp(nanoseconds: int, server_precision: str) -> int:
    factor = _NS_PER_SECOND // _UNITS_PER_SECOND[server_precision]
    if nanoseconds % factor != 0:
        raise ValueError(
            f"Timestamp with nanosecond value {nanoseconds} cannot be represented "
            f"exactly with IoTDB server time precision {server_precision!r}"
        )
    timestamp = nanoseconds // factor
    if not _INT64_MIN <= timestamp <= _INT64_MAX:
        raise ValueError(
            f"Timestamp {timestamp} is out of the IoTDB int64 timestamp range"
        )
    return timestamp


def _date_to_int(value: date, column_name: str) -> int:
    if not _MIN_DATE_YEAR <= value.year <= _MAX_DATE_YEAR:
        raise ValueError(
            f"DATE value {value.isoformat()!r} for column {column_name!r} is out of "
            f"range; years {_MIN_DATE_YEAR}-{_MAX_DATE_YEAR} are supported"
        )
    return value.year * 10_000 + value.month * 100 + value.day


def _to_iotdb_date(value: Any, column_name: str) -> int:
    # DATE values use the calendar date as written: a timezone-aware datetime or
    # ISO 8601 string keeps its own local date and is not converted to UTC.
    if isinstance(value, bool):
        raise TypeError(
            f"Value for DATE column {column_name!r} must be an int, date, datetime, "
            f"or ISO date string, got {type(value)}"
        )
    if isinstance(value, int):
        year, rest = divmod(value, 10_000)
        month, day = divmod(rest, 100)
        try:
            parsed = date(year, month, day)
        except ValueError as exc:
            raise ValueError(
                f"Invalid DATE value {value!r} for column {column_name!r}; "
                "expected an integer in YYYYMMDD format"
            ) from exc
        return _date_to_int(parsed, column_name)
    if isinstance(value, datetime):
        return _date_to_int(value.date(), column_name)
    if isinstance(value, date):
        return _date_to_int(value, column_name)
    if isinstance(value, str):
        text = value.strip()
        try:
            parsed = date.fromisoformat(text)
        except ValueError:
            if text.endswith(("Z", "z")):
                text = f"{text[:-1]}+00:00"
            try:
                parsed = datetime.fromisoformat(text).date()
            except ValueError as exc:
                raise ValueError(
                    f"Invalid DATE value {value!r} for column {column_name!r}"
                ) from exc
        return _date_to_int(parsed, column_name)
    raise TypeError(
        f"Value for DATE column {column_name!r} must be an int, date, datetime, "
        f"or ISO date string, got {type(value)}"
    )


def _infer_precision_from_timestamp(value: Any) -> str:
    if isinstance(value, bool):
        raise IoTDBSinkException(f"Unexpected IoTDB now() value: {value!r}")
    try:
        timestamp = int(value)
    except (TypeError, ValueError) as exc:
        raise IoTDBSinkException(f"Unexpected IoTDB now() value: {value!r}") from exc
    local_ms = int(time.time() * 1000)
    if timestamp == 0 or local_ms == 0:
        raise IoTDBSinkException(
            "Unable to infer the IoTDB server time precision from now(); "
            "pass `server_time_precision` explicitly"
        )
    ratio = abs(timestamp) / abs(local_ms)
    if ratio >= 100_000:
        return "ns"
    if ratio >= 100:
        return "us"
    return "ms"


def _to_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ("true", "1"):
            return True
        if lowered in ("false", "0"):
            return False
    raise IoTDBSinkException(f"Unexpected boolean value from IoTDB: {value!r}")


def _response_error_detail(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return response.text[:500]
    if isinstance(body, dict):
        message = body.get("message") or body.get("desc")
        if message is not None:
            code = body.get("code")
            return f"{message} (code={code})" if code is not None else str(message)
    return str(body)[:500]


def _parse_retry_after(value: Optional[str]) -> float:
    if not value:
        return _DEFAULT_RETRY_AFTER
    try:
        retry_after = float(value)
    except ValueError:
        return _DEFAULT_RETRY_AFTER
    if not math.isfinite(retry_after) or retry_after < 0:
        return _DEFAULT_RETRY_AFTER
    return retry_after


def _is_auth_error(exc: IoTDBSinkException) -> bool:
    return exc.status_code in (401, 403) or exc.code in _AUTH_ERROR_CODES
