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

try:
    from iotdb.Session import Session
    from iotdb.table_session import TableSession, TableSessionConfig
    from iotdb.utils.exception import (
        IoTDBConnectionException,
        StatementExecutionException,
    )
    from iotdb.utils.IoTDBConstants import TSDataType
    from iotdb.utils.Tablet import ColumnType, Tablet
except ImportError as exc:
    raise ImportError(
        'Package "apache-iotdb" is missing: '
        'run "pip install quixstreams[iotdb]" to fix it'
    ) from exc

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
# Transient IoTDB status codes that signal an overloaded server:
# STORAGE_ENGINE_NOT_READY, WRITE_PROCESS_REJECT, INTERNAL_REQUEST_TIME_OUT,
# NUM_REQUESTS_EXCEEDED, NUM_WRITE_REQUESTS_EXCEEDED, WRITE_SIZE_EXCEEDED
_BACKPRESSURE_CODES = {602, 606, 712, 1701, 1704, 1705}
_ERROR_CODE_PREFIX = re.compile(r"^\s*(\d+)\s*:")
_SIMPLE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PRECISION_BY_FRACTION_DIGITS = {3: "ms", 6: "us", 9: "ns"}

_TS_DATA_TYPE_BY_NAME = {
    "BOOLEAN": TSDataType.BOOLEAN,
    "INT32": TSDataType.INT32,
    "INT64": TSDataType.INT64,
    "FLOAT": TSDataType.FLOAT,
    "DOUBLE": TSDataType.DOUBLE,
    "TEXT": TSDataType.TEXT,
    "STRING": TSDataType.STRING,
    "TIMESTAMP": TSDataType.TIMESTAMP,
    "DATE": TSDataType.DATE,
    "BLOB": TSDataType.BLOB,
}

_COLUMN_TYPE_BY_NAME = {
    "TAG": ColumnType.TAG,
    "FIELD": ColumnType.FIELD,
    "ATTRIBUTE": ColumnType.ATTRIBUTE,
}


class IoTDBSinkException(QuixException):
    """Raised when the IoTDB client fails to execute an operation."""


@dataclass(frozen=True)
class _Column:
    name: str
    data_type: TSDataType
    category: ColumnType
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
        port: int,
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
        connection_timeout_ms: Optional[int] = None,
        use_ssl: bool = False,
        ca_certs: Optional[str] = None,
        on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
        on_client_connect_failure: Optional[ClientConnectFailureCallback] = None,
    ):
        """
        A connector to sink processed data to Apache IoTDB.

        It batches processed records in memory per topic partition and writes
        them to IoTDB at the checkpoint using the official Apache IoTDB Python
        client. Both the table model and the tree model are supported.

        The database and the target tables or timeseries must already exist.
        The sink reads their schema from IoTDB before writing and matches record
        fields to columns or measurements by name. The Kafka message timestamp is
        used by default; pass `time_setter` to use a value from the record instead.

        >***NOTE***: IoTDBSink can accept only dictionaries.
        > If the record values are not dicts, you need to convert them to dicts before
        > sinking.

        :param host: IoTDB DataNode hostname or IP address, without a scheme
            (for example, "localhost").
        :param port: IoTDB native RPC port (for example, 6667).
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
        :param batch_size: How many records to send in one insert request. It
            only affects the size of one request, not the number of records
            flushed on each checkpoint. Default - 1000.
        :param connection_timeout_ms: Optional connection timeout in milliseconds.
            Default - `None` (client default).
        :param use_ssl: If `True`, use SSL/TLS for the IoTDB connection.
            Default - `False`.
        :param ca_certs: Optional path to the CA certificate bundle used when
            `use_ssl=True`.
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
        if "://" in host:
            raise ValueError("'host' must be a hostname or IP address without a scheme")
        if (
            isinstance(port, bool)
            or not isinstance(port, int)
            or not 1 <= port <= 65535
        ):
            raise ValueError("'port' must be an integer between 1 and 65535")
        if not database:
            raise ValueError("'database' must not be empty")
        if not username:
            raise ValueError("'username' must not be empty")
        if batch_size < 1:
            raise ValueError("'batch_size' must be at least 1")
        if connection_timeout_ms is not None and connection_timeout_ms <= 0:
            raise ValueError("'connection_timeout_ms' must be positive")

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
        self._host = host
        self._port = port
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
        self._connection_timeout_ms = connection_timeout_ms
        self._use_ssl = use_ssl
        self._ca_certs = ca_certs
        self._session: Optional[Union[Session, TableSession]] = None
        self._table_schemas: dict[str, _TableSchema] = {}
        self._device_schemas: dict[str, _DeviceSchema] = {}

    def setup(self):
        self._close_session()
        self._table_schemas.clear()
        self._device_schemas.clear()
        self._server_precision = self._configured_server_precision
        try:
            self._session = self._create_session()
            if self._configured_server_precision is None:
                self._server_precision = self._detect_server_precision()
        except IoTDBSinkException:
            self._close_session()
            raise
        except (IoTDBConnectionException, StatementExecutionException) as exc:
            self._close_session()
            raise IoTDBSinkException(
                f"Failed to connect to IoTDB at {self._host}:{self._port}: {exc}"
            ) from exc
        except Exception:
            self._close_session()
            raise

    def _create_session(self) -> Union[Session, TableSession]:
        if self._model == "table":
            config = TableSessionConfig(
                node_urls=[_node_url(self._host, self._port)],
                username=self._username,
                password=self._password,
                database=self._database,
                use_ssl=self._use_ssl,
                ca_certs=self._ca_certs,
                connection_timeout_in_ms=self._connection_timeout_ms,
            )
            return TableSession(config)

        session = Session(
            host=self._host,
            port=self._port,
            user=self._username,
            password=self._password,
            use_ssl=self._use_ssl,
            ca_certs=self._ca_certs,
            connection_timeout_in_ms=self._connection_timeout_ms,
        )
        try:
            session.open(enable_rpc_compression=False)
        except Exception:
            try:
                session.close()
            except Exception:
                logger.debug("Failed to close IoTDB session", exc_info=True)
            raise
        return session

    def _close_session(self):
        session = self._session
        self._session = None
        if session is not None:
            try:
                session.close()
            except Exception:
                logger.debug("Failed to close IoTDB session", exc_info=True)

    def _require_session(self) -> Union[Session, TableSession]:
        if self._session is None:
            raise RuntimeError(
                "IoTDBSink is not initialized; call setup() before writing"
            )
        return self._session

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
            prepared = [
                (table, tablet)
                for table, records in grouped.items()
                for tablet in self._prepare_table_tablets(table, records)
            ]
            for table, tablet in prepared:
                self._send_table_tablet(table, tablet)
        else:
            prepared = [
                (device, tablet, is_aligned)
                for device, records in grouped.items()
                for tablet, is_aligned in self._prepare_tree_tablets(device, records)
            ]
            for device, tablet, is_aligned in prepared:
                self._send_tree_tablet(device, tablet, is_aligned)

    def _prepare_table_tablets(
        self, table: str, records: list[_Record]
    ) -> list[Tablet]:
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
                if schema.columns_by_lower_name[name.lower()].category
                is ColumnType.ATTRIBUTE
            )
            groups.setdefault(attributes, []).append((record.timestamp, row))

        tablets: list[Tablet] = []
        for rows in groups.values():
            for start in range(0, len(rows), self._batch_size):
                chunk = rows[start : start + self._batch_size]
                present_columns = set().union(*(row.keys() for _, row in chunk))
                columns = [
                    column
                    for column in schema.columns
                    if column.name in present_columns
                ]
                if not columns:
                    raise ValueError(f"No columns to write for IoTDB table {table!r}")
                timestamps = [timestamp for timestamp, _ in chunk]
                values = [
                    [row.get(column.name) for column in columns] for _, row in chunk
                ]
                tablets.append(
                    Tablet(
                        table,
                        [column.name for column in columns],
                        [column.data_type for column in columns],
                        values,
                        timestamps,
                        [column.category for column in columns],
                    )
                )
        return tablets

    def _prepare_tree_tablets(
        self, device: str, records: list[_Record]
    ) -> list[tuple[Tablet, bool]]:
        schema = self._get_device_schema(device)
        rows = []
        for record in records:
            with _record_context(record.location):
                matched = self._match_tree_values(device, record.value, schema)
            rows.append((record.timestamp, matched))

        tablets: list[tuple[Tablet, bool]] = []
        for start in range(0, len(rows), self._batch_size):
            chunk = rows[start : start + self._batch_size]
            present_columns = set().union(*(row.keys() for _, row in chunk))
            columns = [
                column for column in schema.columns if column.name in present_columns
            ]
            if not columns:
                raise ValueError(
                    f"No measurements to write for IoTDB device {device!r}"
                )
            timestamps = [timestamp for timestamp, _ in chunk]
            values = [[row.get(column.name) for column in columns] for _, row in chunk]
            tablets.append(
                (
                    Tablet(
                        device,
                        [column.request_name for column in columns],
                        [column.data_type for column in columns],
                        values,
                        timestamps,
                    ),
                    schema.is_aligned,
                )
            )
        return tablets

    def _send_table_tablet(self, table: str, tablet: Tablet):
        session = self._require_session()
        started = time.monotonic()
        try:
            session.insert(tablet)
        except (IoTDBConnectionException, StatementExecutionException) as exc:
            if _is_backpressure_error(exc):
                logger.warning(
                    "Transient error while writing to IoTDB table %r: %r; "
                    "pausing the partitions for %s seconds",
                    table,
                    exc,
                    _DEFAULT_RETRY_AFTER,
                )
                raise SinkBackpressureError(retry_after=_DEFAULT_RETRY_AFTER) from exc
            self._table_schemas.pop(table.lower(), None)
            raise IoTDBSinkException(
                f"Failed to write to IoTDB table {table!r}: {exc}"
            ) from exc
        elapsed = round(time.monotonic() - started, 2)
        timestamps = tablet.get_timestamps()
        logger.info(
            "Sent %d records to IoTDB table %r; "
            "min_timestamp=%s max_timestamp=%s time_elapsed=%ss",
            len(timestamps),
            table,
            min(timestamps),
            max(timestamps),
            elapsed,
        )

    def _send_tree_tablet(self, device: str, tablet: Tablet, is_aligned: bool):
        session = self._require_session()
        started = time.monotonic()
        try:
            if is_aligned:
                session.insert_aligned_tablet(tablet)
            else:
                session.insert_tablet(tablet)
        except (IoTDBConnectionException, StatementExecutionException) as exc:
            if _is_backpressure_error(exc):
                logger.warning(
                    "Transient error while writing to IoTDB device %r: %r; "
                    "pausing the partitions for %s seconds",
                    device,
                    exc,
                    _DEFAULT_RETRY_AFTER,
                )
                raise SinkBackpressureError(retry_after=_DEFAULT_RETRY_AFTER) from exc
            self._device_schemas.pop(device, None)
            raise IoTDBSinkException(
                f"Failed to write to IoTDB device {device!r}: {exc}"
            ) from exc
        elapsed = round(time.monotonic() - started, 2)
        timestamps = tablet.get_timestamps()
        logger.info(
            "Sent %d records to IoTDB device %r; "
            "min_timestamp=%s max_timestamp=%s time_elapsed=%ss",
            len(timestamps),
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
            if column.category is ColumnType.FIELD:
                has_field = True
            elif column.category is ColumnType.ATTRIBUTE and raw_value is None:
                # A None ATTRIBUTE value keeps the stored attribute unchanged.
                continue
            matched[column.name] = self._convert_value(raw_value, column)
        if not seen_keys:
            raise ValueError(
                f"No fields from the record match columns of IoTDB table {table!r}"
            )
        if not has_field:
            field_names = [
                column.name
                for column in schema.columns
                if column.category is ColumnType.FIELD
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
        if column.category in (ColumnType.TAG, ColumnType.ATTRIBUTE):
            if isinstance(value, (str, int, float, bool)):
                return str(value)
            raise TypeError(
                f"Value for {column.category.name} column {column.name!r} must be "
                f"a scalar, got {type(value)}"
            )
        data_type = column.data_type
        if data_type in (TSDataType.STRING, TSDataType.TEXT):
            if not isinstance(value, str):
                raise TypeError(
                    f"Value for {data_type.name} column {column.name!r} must be a "
                    f"string, got {type(value)}"
                )
            return value
        if data_type is TSDataType.BOOLEAN:
            if not isinstance(value, bool):
                raise TypeError(
                    f"Value for column {column.name!r} must be a boolean, "
                    f"got {type(value)}"
                )
            return value
        if data_type in (TSDataType.INT32, TSDataType.INT64):
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(
                    f"Value for {data_type.name} column {column.name!r} must be an "
                    f"integer, got {type(value)}"
                )
            low, high = (
                (_INT32_MIN, _INT32_MAX)
                if data_type is TSDataType.INT32
                else (_INT64_MIN, _INT64_MAX)
            )
            if not low <= value <= high:
                raise ValueError(
                    f"Value {value} is out of range for {data_type.name} column "
                    f"{column.name!r}"
                )
            return value
        if data_type in (TSDataType.FLOAT, TSDataType.DOUBLE):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise TypeError(
                    f"Value for {data_type.name} column {column.name!r} must be a "
                    f"number, got {type(value)}"
                )
            try:
                float_value = float(value)
            except OverflowError as exc:
                raise ValueError(
                    f"Value {value} is out of range for {data_type.name} column "
                    f"{column.name!r}"
                ) from exc
            if not math.isfinite(float_value):
                raise ValueError(
                    f"Value for {data_type.name} column {column.name!r} must be "
                    f"finite, got {value!r}"
                )
            if data_type is TSDataType.FLOAT and not _fits_float32(float_value):
                raise ValueError(
                    f"Value {value} is out of range for FLOAT column "
                    f"{column.name!r}"
                )
            return float_value
        if data_type is TSDataType.TIMESTAMP:
            if isinstance(value, int) and not isinstance(value, bool):
                if not _INT64_MIN <= value <= _INT64_MAX:
                    raise ValueError(
                        f"Value {value} is out of range for TIMESTAMP column "
                        f"{column.name!r}"
                    )
                return value
            return self._datish_to_server_timestamp(value, column.name)
        if data_type is TSDataType.DATE:
            return _to_iotdb_date(value, column.name)
        if data_type is TSDataType.BLOB:
            if isinstance(value, bytearray):
                return bytes(value)
            if isinstance(value, (str, bytes)):
                return value
            raise TypeError(
                f"Value for BLOB column {column.name!r} must be a string or bytes, "
                f"got {type(value)}"
            )
        raise IoTDBSinkException(
            f"Unsupported IoTDB data type {data_type!r} for column {column.name!r}"
        )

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
        result = self._query(f"DESC {_quote_identifier(table)}")
        name_index = _find_column(result, "ColumnName")
        type_index = _find_column(result, "DataType")
        category_index = _find_column(result, "Category")
        columns = []
        for row in result.rows:
            category_name = str(row[category_index]).upper()
            if category_name == "TIME":
                continue
            try:
                category = _COLUMN_TYPE_BY_NAME[category_name]
            except KeyError as exc:
                raise IoTDBSinkException(
                    f"IoTDB table {table!r} has unsupported column category "
                    f"{category_name!r} for column {row[name_index]!r}"
                ) from exc
            type_name = str(row[type_index]).upper()
            try:
                data_type = _TS_DATA_TYPE_BY_NAME[type_name]
            except KeyError as exc:
                raise IoTDBSinkException(
                    f"IoTDB table {table!r} has unsupported data type "
                    f"{type_name!r} for column {row[name_index]!r}"
                ) from exc
            columns.append(
                _Column(
                    name=str(row[name_index]),
                    data_type=data_type,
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
        devices = self._query(f"SHOW DEVICES {device}")
        device_index = _find_column(devices, "Device")
        aligned_index = _find_column(devices, "IsAligned")
        is_aligned: Optional[bool] = None
        for row in devices.rows:
            if _normalize_tree_path(str(row[device_index])) == device:
                is_aligned = _to_bool(row[aligned_index])
                break
        if is_aligned is None:
            raise IoTDBSinkException(f"IoTDB device {device!r} does not exist")
        series = self._query(f"SHOW TIMESERIES {device}.*")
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
            type_name = str(row[type_index]).upper()
            try:
                data_type = _TS_DATA_TYPE_BY_NAME[type_name]
            except KeyError as exc:
                raise IoTDBSinkException(
                    f"IoTDB device {device!r} has unsupported data type "
                    f"{type_name!r} for measurement {measurement!r}"
                ) from exc
            columns.append(
                _Column(
                    name=measurement,
                    data_type=data_type,
                    category=ColumnType.FIELD,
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

    def _query(self, sql: str, *, allow_backpressure: bool = True) -> _QueryResult:
        session = self._require_session()
        dataset = None
        try:
            dataset = session.execute_query_statement(sql)
            return _read_query_result(dataset)
        except (IoTDBConnectionException, StatementExecutionException) as exc:
            if allow_backpressure and _is_backpressure_error(exc):
                logger.warning(
                    "Transient error while querying IoTDB (%s): %r; "
                    "pausing the partitions for %s seconds",
                    sql,
                    exc,
                    _DEFAULT_RETRY_AFTER,
                )
                raise SinkBackpressureError(retry_after=_DEFAULT_RETRY_AFTER) from exc
            raise IoTDBSinkException(f"IoTDB query failed ({sql}): {exc}") from exc
        finally:
            if dataset is not None:
                try:
                    dataset.close_operation_handle()
                except Exception:
                    logger.debug(
                        "Failed to close IoTDB query operation handle", exc_info=True
                    )

    def _detect_server_precision(self) -> str:
        try:
            precision = self._read_precision_from_variables()
        except IoTDBSinkException as exc:
            logger.debug(
                "Failed to read IoTDB timestamp precision from SHOW VARIABLES: %s",
                exc,
            )
        else:
            if precision is not None:
                return precision
        try:
            precision = self._read_precision_from_current_timestamp()
        except IoTDBSinkException as exc:
            raise IoTDBSinkException(
                "Unable to determine the IoTDB server timestamp precision. "
                "Pass the `server_time_precision` argument explicitly "
                f"('ms', 'us', or 'ns'). Original error: {exc}"
            ) from exc
        logger.debug("Detected IoTDB server timestamp precision: %s", precision)
        return precision

    def _read_precision_from_variables(self) -> Optional[str]:
        result = self._query("SHOW VARIABLES", allow_backpressure=False)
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

    def _read_precision_from_current_timestamp(self) -> str:
        # This query is available to accounts without the SYSTEM privilege, so it
        # is used when SHOW VARIABLES is not permitted.
        result = self._query("SHOW CURRENT_TIMESTAMP", allow_backpressure=False)
        current_index = _find_column(result, "CurrentTimestamp")
        if not result.rows:
            raise IoTDBSinkException("IoTDB returned no current timestamp")
        value = result.rows[0][current_index]
        if value is None:
            raise IoTDBSinkException("IoTDB returned an empty current timestamp")
        return _precision_from_timestamp_string(str(value))


def _read_query_result(dataset) -> _QueryResult:
    if dataset is None:
        raise IoTDBSinkException("IoTDB did not return a query result")
    column_names = tuple(str(name) for name in dataset.get_column_names())
    rows = []
    while dataset.has_next():
        record = dataset.next()
        if record is None:
            break
        fields = list(record.get_fields() or ())
        values = [
            None if field is None or field.is_null() else field.get_string_value()
            for field in fields
        ]
        if len(values) + 1 == len(column_names):
            values.insert(0, record.get_timestamp())
        elif len(values) != len(column_names):
            raise IoTDBSinkException(
                f"IoTDB query returned {len(values)} fields for "
                f"{len(column_names)} columns"
            )
        rows.append(tuple(values))
    return _QueryResult(column_names=column_names, rows=tuple(rows))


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


def _node_url(host: str, port: int) -> str:
    if host.startswith("[") and host.endswith("]"):
        return f"{host}:{port}"
    if ":" in host:
        return f"[{host}]:{port}"
    return f"{host}:{port}"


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


def _to_iotdb_date(value: Any, column_name: str) -> date:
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
    elif isinstance(value, datetime):
        parsed = value.date()
    elif isinstance(value, date):
        parsed = value
    elif isinstance(value, str):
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
    else:
        raise TypeError(
            f"Value for DATE column {column_name!r} must be an int, date, datetime, "
            f"or ISO date string, got {type(value)}"
        )
    if not _MIN_DATE_YEAR <= parsed.year <= _MAX_DATE_YEAR:
        raise ValueError(
            f"DATE value {parsed.isoformat()!r} for column {column_name!r} is out of "
            f"range; years {_MIN_DATE_YEAR}-{_MAX_DATE_YEAR} are supported"
        )
    return parsed


def _precision_from_timestamp_string(value: str) -> str:
    """
    Derive the server timestamp precision from a formatted TIMESTAMP value.

    The native client formats TIMESTAMP fields using the server precision from the
    session handshake, so the fractional second has 3, 6, or 9 digits for a
    millisecond, microsecond, or nanosecond server.
    """
    match = re.search(r"\.(\d+)", value)
    if match is None:
        raise IoTDBSinkException(
            f"Unable to determine the IoTDB server time precision from {value!r}"
        )
    precision = _PRECISION_BY_FRACTION_DIGITS.get(len(match.group(1)))
    if precision is None:
        raise IoTDBSinkException(
            f"Unable to determine the IoTDB server time precision from {value!r}"
        )
    return precision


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


def _error_code(exc: Exception) -> Optional[int]:
    match = _ERROR_CODE_PREFIX.match(str(exc))
    if match is None:
        return None
    try:
        return int(match.group(1))
    except ValueError:
        return None


def _is_backpressure_error(exc: Exception) -> bool:
    if isinstance(exc, IoTDBConnectionException):
        return True
    if isinstance(exc, StatementExecutionException):
        return _error_code(exc) in _BACKPRESSURE_CODES
    return False
