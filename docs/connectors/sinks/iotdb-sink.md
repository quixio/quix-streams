# Apache IoTDB Sink

!!! info

    This is a **Community** connector. Test it before using in production.

    To learn more about differences between Core and Community connectors, see the [Community and Core Connectors](../community-and-core.md) page.

Apache IoTDB is an open-source time-series database designed for IoT data management.

Quix Streams provides a sink to write processed data to IoTDB through the IoTDB REST API.
Both the IoTDB table model and tree model are supported.

## How To Install

`IoTDBSink` uses the `httpx` dependency that is already included with Quix Streams,
so no extra packages are required:

```bash
pip install quixstreams
```

## Prerequisites

- An Apache IoTDB server with the REST service enabled. Set
  `enable_rest_service=true` in `iotdb-system.properties` and restart the server.
  The default REST port is `18080`. The sink is tested with IoTDB 2.0.10 and 2.0.12.
- A database and the target tables or timeseries created in IoTDB. `IoTDBSink`
  reads their schema and writes to existing columns or measurements.
- Credentials with permission to read the schema and insert data.

## How To Use

### Table Model

Create the database and table first, for example:

```sql
CREATE DATABASE factory;
CREATE TABLE sensor_data (
    device_id STRING TAG,
    region STRING TAG,
    model STRING ATTRIBUTE,
    temperature FLOAT FIELD,
    humidity DOUBLE FIELD,
    status BOOLEAN FIELD
);
```

Then create `IoTDBSink` with `model="table"` and pass it to
`StreamingDataFrame.sink()`:

```python
from quixstreams import Application
from quixstreams.sinks.community.iotdb import IoTDBSink

app = Application(broker_address="localhost:9092")
topic = app.topic("sensor-data")

table_sink = IoTDBSink(
    host="http://localhost:18080",
    database="factory",
    username="root",
    password="root",
    model="table",
    table="sensor_data",
)

sdf = app.dataframe(topic)
sdf.sink(table_sink)

if __name__ == "__main__":
    app.run()
```

A record such as:

```json
{
    "device_id": "d1",
    "region": "EU",
    "model": "M1",
    "temperature": 21.5,
    "humidity": 50.5,
    "status": true
}
```

is written as a row in `factory.sensor_data`. Record fields are matched to table
columns by name, ignoring case. Fields that are not present in the table schema are
ignored. Missing values are written as NULL. TAG and ATTRIBUTE values are sent as
strings, and FIELD values are validated against the column type.

`table` can also be a callable that receives the message value and returns a table
name, which allows records to be routed to different tables:

```python
table_sink = IoTDBSink(
    host="http://localhost:18080",
    database="factory",
    username="root",
    password="root",
    model="table",
    table=lambda row: row["table_name"],
)
```

### Tree Model

Create the database and timeseries first, for example:

```sql
CREATE DATABASE root.factory;
CREATE TIMESERIES root.factory.dev1.temperature WITH DATATYPE=FLOAT, ENCODING=PLAIN;
CREATE TIMESERIES root.factory.dev1.humidity WITH DATATYPE=DOUBLE, ENCODING=PLAIN;
```

Then create `IoTDBSink` with `model="tree"`:

```python
from quixstreams import Application
from quixstreams.sinks.community.iotdb import IoTDBSink

app = Application(broker_address="localhost:9092")
topic = app.topic("sensor-data")

tree_sink = IoTDBSink(
    host="http://localhost:18080",
    database="root.factory",
    username="root",
    password="root",
    model="tree",
    device=lambda row: row["device_id"],
)

sdf = app.dataframe(topic)
sdf.sink(tree_sink)

if __name__ == "__main__":
    app.run()
```

With a record such as:

```json
{
    "device_id": "dev1",
    "temperature": 21.5,
    "humidity": 50.5
}
```

the device path is composed from `database` and `device`, so this record is written to
`root.factory.dev1`. `device` can be a static path relative to the database or a
callable that receives the message value and returns one. Record fields are matched to
measurement names exactly, and fields that are not measurements of the device are
ignored.

## How It Works

`IoTDBSink` is a batching sink. It accumulates records in memory per topic partition
and writes them to IoTDB when a checkpoint is committed. Records are grouped by table
(for the table model) or by device (for the tree model), and each request contains up
to `batch_size` records.

The sink reads the table schema with `DESC <table>` or the device schema with
`SHOW DEVICES` and `SHOW TIMESERIES` before writing. The schema is cached per table or
device and refreshed after a failed insert.

### Timestamps

By default, the Kafka message timestamp in milliseconds is used. Set `time_setter` to
a field name or callable to use another timestamp from the record. Integer timestamps
are interpreted using `time_precision` ("s", "ms", "us", or "ns"); ISO 8601 strings,
`datetime`, and `date` values are converted to the server timestamp precision.

The sink detects the server timestamp precision from `SHOW VARIABLES`. For the table
model, it falls back to a `now()` query if the account cannot run `SHOW VARIABLES`.
For the tree model, pass `server_time_precision` explicitly when the account lacks the
`SYSTEM` privilege. A timestamp that cannot be represented exactly at the server
precision is rejected instead of being truncated.

### Data Types

Field values are validated against the column or measurement data types read from
IoTDB:

- `BOOLEAN` accepts booleans.
- `INT32` and `INT64` accept integers within their range.
- `FLOAT` and `DOUBLE` accept finite numbers.
- `STRING` and `TEXT` accept strings.
- `TIMESTAMP` accepts integer server-precision timestamps and `datetime` or ISO 8601
  strings.
- `DATE` accepts integers, `date`, `datetime`, or ISO date strings.

TAG and ATTRIBUTE columns accept scalar values and are sent as strings. Values for
unknown schema types are passed through to IoTDB.

### Delivery Guarantees

`IoTDBSink` provides at-least-once delivery guarantees. When a checkpoint fails, the
records are processed again. IoTDB applies last-write-wins semantics for rows with the
same timestamp and device/table identity, so rewriting identical data is safe. The sink
treats HTTP 429 and 503 responses as backpressure and pauses the affected partitions
using `SinkBackpressureError`.

## Configuration

Required parameters:

- `host`: IoTDB REST service address in the format `http[s]://<host>[:<port>]`, for
  example `http://localhost:18080`.
- `database`: The database name for the table model (for example `factory`) or the
  database path for the tree model (for example `root.factory`).
- `username`: IoTDB username.
- `password`: IoTDB password.
- `model`: IoTDB data model to write to, either `"table"` or `"tree"`. Default:
  `"table"`.
- `table`: Table name for the table model, as a string or a callable that receives the
  message value and returns a string. Required when `model="table"`.
- `device`: Device path for the tree model, relative to `database`, as a string or a
  callable that receives the message value and returns a string. Required when
  `model="tree"`.

Optional parameters:

- `time_setter`: A field name or callable that returns the record timestamp. The
  callable receives the message value. It can return an integer, an ISO 8601 string,
  a `datetime`, a `date`, or `None` to use the Kafka timestamp. Default: `None`.
- `time_precision`: Precision of integer timestamps returned by `time_setter`. One of
  `"s"`, `"ms"`, `"us"`, `"ns"`. Default: `"ms"`.
- `server_time_precision`: IoTDB server timestamp precision, one of `"ms"`, `"us"`,
  `"ns"`. If omitted, the sink reads it from IoTDB. Default: `None`.
- `batch_size`: Number of records to send in one insert request. This only affects
  request size, not the number of records flushed on each checkpoint. Default: `1000`.
- `request_timeout_ms`: HTTP request timeout in milliseconds. Default: `10000`.
- `verify_ssl`: If `True`, verifies the SSL certificate. Default: `True`.
- `on_client_connect_success`: Optional callback called after a successful connection.
- `on_client_connect_failure`: Optional callback called after a failed connection. It
  receives the raised exception and should re-raise or resolve it.

See the [IoTDBSink API](../../api-reference/sinks.md#iotdbsink) page for the full
parameter list.

## Testing Locally

You can test the sink against a local IoTDB instance using Docker:

```bash
docker run --rm -d --name iotdb \
    -p 18080:18080 \
    -e enable_rest_service=true \
    apache/iotdb:2.0.12-standalone
```

The REST service is then available at `http://localhost:18080` with the default
`root`/`root` credentials. Create the database and table or timeseries shown in the
examples above, or use the IoTDB CLI, before running the sink.

When finished, stop the container:

```bash
docker stop iotdb
```
