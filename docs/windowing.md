# Windowed Aggregations


## What Are Windows?
In stream processing, windows are used to divide endless streams of events into finite time-based or count-based intervals.

With windows, you can calculate such aggregations as:

- Total of website visitors for every hour
- The average speed of a vehicle over the last 10 minutes
- Maximum temperature of a sensor observed over 30 second ranges
- Give a user a reward after 10 successful actions


## Types of Time in Streaming

There are two types of time in streaming systems:

1. **Event time** - the time when the event happened. 
2. **Processing time** - the time when the event is processed by the system


!!! info  

    In Quix Streams, **windows always use event time**.
    The event time is obtained from the timestamps of incoming Kafka messages.

    The application tracks the event time for each **topic partition** as a **watermark**:
    a timestamp below which no more events are expected.

    The watermark is used to close the windows and to determine whether the incoming event is late or on-time.  
    See [How windows are closed](#how-windows-are-closed) for more details.  
    See [Lateness and Out-of-Order Processing](#lateness-and-out-of-order-processing) for more info about lateness.
    
 
### Extracting timestamps from messages
By default, Quix Streams uses Kafka message timestamps to determine the time of the event.  

But sometimes the time information may be encoded into the message payload or headers.  
To use a different timestamp in window aggregations, you need to provide a 
**timestamp extractor** to `Application.topic()`.

A timestamp extractor is a callable object accepting these positional arguments:

1. Message value
2. Message headers
3. Kafka message timestamp in milliseconds
4. Kafka timestamp type.

Kafka timestamp type can have these values:

   * `0` - timestamp not available, 
   * `1` - "create time" (specified by a producer) 
   * `2` - "log-append time" (when the broker received a message)

Timestamp extractor must always return timestamp **as an integer in milliseconds**.

Example:

```python
from quixstreams import Application
from quixstreams.models import TimestampType
from typing import Any, Optional, List, Tuple

# Create an Application
app = Application(...)


def custom_ts_extractor(
    value: Any,
    headers: Optional[List[Tuple[str, bytes]]],
    timestamp: float,
    timestamp_type: TimestampType,
) -> int:
    """
    Specifying a custom timestamp extractor to use the timestamp from the message payload 
    instead of Kafka timestamp.
    """
    return value["timestamp"]

# Passing the timestamp extractor to the topic.
# The window functions will now use the extracted timestamp instead of the Kafka timestamp.
topic = app.topic("input-topic", timestamp_extractor=custom_ts_extractor)

# Create a StreamingDataFrame and keep processing
sdf = app.dataframe(topic)

if __name__ == '__main__':
    app.run()
```

### Timestamps of the aggregation results

Since version 2.6, all windowed aggregations always set timestamps equal to the start of the window.

**Example:**

```python
from datetime import timedelta
from quixstreams import Application
from quixstreams.dataframe.windows import Min

app = Application(...)

sdf = app.dataframe(...)

# Input:
# value={"temperature" : 9999}, key="sensor_1", timestamp=10001

sdf = (
    # Define a tumbling window of 10 seconds
    sdf.tumbling_window(timedelta(seconds=10))

    # Calculate the minimum temperature 
    .agg(minimum_temperature=Min("temperature"))

    # Emit results for every incoming message
    .current()
)
# Output:
# value={
#   'start': 10000, 
#   'end': 20000, 
#   'minimum_temperature': 9999  - minimum temperature
# }, 
# key="sensor_1",
# timestamp=10000 - timestamp equals to the window start timestamp

```

## Time-based Tumbling Windows
Tumbling windows slice time into non-overlapping intervals of a fixed size. 

For example, a tumbling window of 1 hour will generate the following intervals:

```
                Tumbling Windows
                
Time    
[00:00, 01:00):     .....
[01:00, 02:00):          .....
[02:00, 03:00):               .....
[03:00, 04:00):                    .....
```
Note that the start of the interval is inclusive and the end is exclusive.

In tumbling windows, each timestamp can be assigned only to a **single** interval.  
For example, a timestamp `00:33:13` will be assigned to an interval 
`00:00:00 - 01:00:00` for a tumbling window of 1 hour.


**Example:**

Imagine you receive temperature readings from sensors, and you need to calculate average temperature for each hour, and produce updates for each incoming message.
The message key is a sensor ID, so the aggregations will be grouped by each sensor.

Input:

(Here the `"timestamp"` column illustrates Kafka message timestamps)
```json
{"temperature": 30, "timestamp": 100}
{"temperature": 29, "timestamp": 200}
{"temperature": 28, "timestamp": 300}
```

Expected output:

```json
{"avg_temperature": 30, "start": 0, "end": 3600000}
{"avg_temperature": 29.5, "start": 0, "end": 3600000}
{"avg_temperature": 29, "start": 0, "end": 3600000}
```

Here is how to do it using tumbling windows: 

```python
from datetime import timedelta
from quixstreams import Application
from quixstreams.dataframe.windows import Mean

app = Application(...)
sdf = app.dataframe(...)


sdf = (
    # Define a tumbling window of 1 hour
    # You can also pass duration_ms as an integer of milliseconds
    sdf.tumbling_window(duration_ms=timedelta(hours=1))

    # Specify the "mean" aggregate function
    .agg(avg_temperature=Mean("temperature"))

    # Emit updates for each incoming message
    .current()
)

```

## Count-based Tumbling Windows

Count-based Tumbling Windows slice incoming events into batches of a fixed size.

For example, a tumbling window configured with a count of 4 will batch and aggregate message 1 to 4, then 5 to 8, 9 to 12 and so on. 

```
Count       Tumbling Windows
[0, 3]  : ....
[4, 7]  :     ....
[8, 11] :         ....
[12, 15] :            ....
```

In a tumbling window each message is only assigned to a **single** interval.

**Example**

Imagine you have to interact with an external HTTP API. To optimize your data analysis pipeline, you want to batch data before sending it to the external API. In this example, we batch data from 3 messages before sending the request.

Input:

(Here the `"offset"` column illustrates Kafka message offset)
```json
{"data": 100, "timestamp": 121, "offset": 1}
{"data": 50, "timestamp": 165, "offset": 2}
{"data": 200, "timestamp": 583, "offset": 3}
```

Expected window output:

```json
{"data": [100, 50, 200], "start": 121, "end": 583}
```

Here is how to do it using tumbling windows: 

```python
import time
import json
import urllib.request

from datetime import timedelta
from quixstreams import Application
from quixstreams.dataframe.windows import Collect

def external_api(value):
    with urllib.request.urlopen("https://example.com", data=json.dumps(value["data"])) as rep:
        return response.read()

app = Application(...)
sdf = app.dataframe(...)


sdf = (
    # Define a count-based tumbling window of 3 events
    sdf.tumbling_count_window(count=3)

    # Specify the "collect" aggregate function
    .agg(data=Collect())

    # Emit updates once the window is closed
    .final()
)

# Send a request to the external API
# sdf.apply(external_api)

```

## Time-based Hopping Windows
Hopping windows slice time into overlapping intervals of a fixed size and with a fixed step.

For example, a hopping window of 1 hour with a step of 10 minutes will generate the following intervals:

```
               Hopping Windows
               
Time    
[00:00, 01:00):     .....
[00:10, 01:10):       .....
[00:20, 01:20):         .....
[00:30, 01:30):           .....

```
   
Note that the start of the interval is inclusive and the end is exclusive.

In hopping windows, each timestamp can be assigned to multiple intervals, because these
intervals overlap.

For example, a timestamp `00:33:13` will match two intervals for a hopping window of 1 hour with a 30 minute step:

   - `00:00:00 - 01:00:00`
   - `00:30:00 - 01:30:00`

    
**Example:**

Imagine you receive temperature readings from sensors, and you need to calculate average temperature for each hour with 10 minutes hop, and produce updates for each incoming message.
The message key is a sensor ID, so the aggregations will be grouped by each sensor.

Input:  
(Here the `"timestamp"` column illustrates Kafka message timestamps)

```json
{"temperature": 30, "timestamp": 50000}
{"temperature": 29, "timestamp": 60000}
{"temperature": 28, "timestamp": 62000}
```

Expected output:

```json
{"avg_temperature": 30, "start": 0, "end": 3600000}

{"avg_temperature": 29.5, "start": 0, "end": 3600000}
{"avg_temperature": 30, "start": 60000, "end": 4200000}

{"avg_temperature": 29, "start": 0, "end": 3600000}
{"avg_temperature": 28.5, "start": 60000, "end": 4200000}
```


```python
from datetime import timedelta
from quixstreams import Application
from quixstreams.dataframe.windows import Mean

app = Application(...)
sdf = app.dataframe(...)

sdf = (
    # Define a hopping window of 1h with 10m step
    # You can also pass duration_ms and step_ms as integers of milliseconds
    sdf.hopping_window(duration_ms=timedelta(hours=1), step_ms=timedelta(minutes=10))

    # Specify the "mean" aggregate function
    .agg(avg_temperature=Mean("temperature"))

    # Emit updates for each incoming message
    .current()
)

```

## Count-based Hopping Windows

Count-based Hopping Windows slice incoming messages into overlapping batches of a fixed size with a fixed step.

For example, a hopping windows of 6 messages with a step of 2 messages will generate the following windows:

```
Count       Hopping Windows
[0, 5]  : ......
[2, 7]  :   ......
[4, 9]  :     ......
[6, 11] :       ......
```

In hopping windows each message can be assigned to multiple windows because the windows overlap.

## Time-based Sliding Windows
Sliding windows are overlapping time-based windows that advance with each incoming message, rather than at fixed time intervals like hopping windows. They have a fixed 1 ms resolution and perform better and are less resource-intensive than hopping windows with a 1 ms step. Sliding windows do not produce redundant windows; every interval has a distinct aggregation.

Sliding windows provide optimal performance for tasks requiring high-precision real-time monitoring. However, if the task is not time-critical or the data stream is extremely dense, tumbling or hopping windows may perform better.

For example, a sliding window of 1 hour will generate the following intervals as messages A, B, C, and D arrive:

```
                Sliding Windows

Time
[00:00:00.000, 01:00:00.000):  ......A
[00:00:00.001, 01:00:00.001):   ......B
[00:00:00.003, 01:00:00.003):     ......C
[00:00:00.006, 01:00:00.006):        ......D

```
   
Note that both the start and the end of the interval are inclusive.

In sliding windows, each timestamp can be assigned to multiple intervals because these intervals overlap.

For example, a timestamp `01:33:13.000` will match intervals for all messages incoming between `01:33:13.000` and `02:33:13.000`. Borderline windows including this timestamp will be:

   - `00:33:13.000 - 01:33:13.000`
   - `01:33:13.000 - 02:33:13.000`

    
**Example:**

Imagine you receive temperature readings from sensors, and you need to calculate the average temperature for the last hour, producing updates for each incoming message. The message key is a sensor ID, so the aggregations will be grouped by each sensor.

Input:  
(Here the `"timestamp"` column illustrates Kafka message timestamps)

```json
{"temperature": 30, "timestamp": 3600000}
{"temperature": 29, "timestamp": 4800000}
{"temperature": 28, "timestamp": 4800001}
{"temperature": 27, "timestamp": 7200000}
{"temperature": 26, "timestamp": 7200001}
```

Expected output:

```json
{"avg_temperature": 30, "start": 0, "end": 3600000}
{"avg_temperature": 29.5, "start": 1200000, "end": 4800000}
{"avg_temperature": 29, "start": 1200001, "end": 4800001}
{"avg_temperature": 28.5, "start": 3600000, "end": 7200000}
{"avg_temperature": 27.5, "start": 3600001, "end": 7200001}  # reading 30 is outside of the window
```


```python
from datetime import timedelta
from quixstreams import Application
from quixstreams.dataframe.windows import Mean

app = Application(...)
sdf = app.dataframe(...)

sdf = (
    # Define a sliding window of 1h
    # You can also pass duration_ms as integer of milliseconds
    sdf.sliding_window(duration_ms=timedelta(hours=1))

    # Specify the "mean" aggregate function
    .agg(avg_temperature=Mean("temperature"))

    # Emit updates for each incoming message
    .current()
)

```

## Count-based Sliding Windows

Sliding windows are overlapping windows that advance with each incoming message. They are equal to count-based hopping windows with a step of 1.

For example a sliding window of 4 messages will generate the following windows:

```
Count       Sliding Windows
[0, 3]  : ....
[1, 4]  :  ....
[2, 5]  :   ....
[3, 6]  :    ....
```

In sliding windows each message is assigned to multiple windows because the windows overlap.

**Example**

Imagine you receive information about customer purchase in a store and you want to know the average amount of the last 3 purchases.

Input:

(Here the `"offset"` column illustrates Kafka message offset)
```json
{"amount": 100, "timestamp": 121, "offset": 1}
{"amount": 60, "timestamp": 165, "offset": 2}
{"amount": 200, "timestamp": 583, "offset": 3}
{"amount": 40, "timestamp": 723, "offset": 4}
{"amount": 120, "timestamp": 1009, "offset": 5}
{"amount": 80, "timestamp": 1242, "offset": 6}
```

Expected window output:

```json
{"average": 120, "start": 121, "end": 583}
{"average": 100, "start": 165, "end": 723}
{"average": 120, "start": 583, "end": 1009}
{"average": 80, "start": 723, "end": 1242}

```

Here is how to do it using sliding windows: 

```python
from datetime import timedelta
from quixstreams import Application
from quixstreams.dataframe.windows import Mean

app = Application(...)
sdf = app.dataframe(...)


sdf = (
    # Define a count-based sliding window of 3 events
    sdf.sliding_count_window(count=3)

    # Specify the "mean" aggregate function
    .agg(average=Mean("amount"))

    # Emit updates once the window is closed
    .final()
)

```

## Lateness and Out-of-Order Processing
When working with event time, some events may be processed later than they're supposed to.  
Such events are called **"out-of-order"** because they violate the expected order of time in the data stream. 

Example:

- A moving vehicle sends telemetry data, and it suddenly enters a zone without network coverage between 10:00 and 10:20
- At 10:21, the vehicle is back online. It can now send the telemetry for the period of 10:00 - 10:20.
- The events that happened at 10:00 are processed only at 10:21, i.e. ~20 minutes later.


### Processing late events with a "grace period"
To account for late events, windows in Quix Streams employ the concept of a **"grace period"**.

By default, events are dropped (and are not processed) when they arrive after reaching the end of the window.

But you can tell the window to wait for a certain period before closing itself.  
To do that, you must specify a grace period.

Example:

```python
from datetime import timedelta
from quixstreams import Application

app = Application(...)
sdf = app.dataframe(...)

# Define a 1 hour tumbling window with a grace period of 10 seconds.
# It will inform the application to wait an additional 10 seconds of event time before considering the 
# particular window closed
sdf.tumbling_window(timedelta(hours=1), grace_ms=timedelta(seconds=10))
```

The appropriate value for a grace period varies depending on the use case.


### Reacting on late events 
!!! info New in v3.8.0

To react on late records coming into time windows, you can pass the `on_late` callbacks to `.tumbling_window()`, `.hopping_window()` and `.sliding_window()` methods.

You can use this callback to customize the logging of such messages or to send them to some dead-letter queue, for example.

**How it works**:

- If the `on_late` callback is not provided (default), the application will simply log the late events.
- The same will happen when the callback returns `True`.
- When the callback returns `False`, no logs will be produced. 


**Example**:

```python
from typing import Any

from datetime import timedelta
from quixstreams import Application

app = Application(...)
sdf = app.dataframe(...)


def on_late(
    value: Any,         # Record value
    key: Any,           # Record key
    timestamp_ms: int,  # Record timestamp
    late_by_ms: int,    # How late the record is in milliseconds
    start: int,         # Start of the target window
    end: int,           # End of the target window
    name: str,          # Name of the window state store
    topic: str,         # Topic name
    partition: int,     # Topic partition
    offset: int,        # Message offset
) -> bool:
    """
    Define a callback to react on late records coming into windowed aggregations.
    Return `False` to suppress the default logging behavior.
    """
    print(f"Late message is detected at the window {(start, end)}")
    return False

# Define a 1-hour tumbling window and provide the "on_late" callback to it
sdf.tumbling_window(timedelta(hours=1), on_late=on_late)


# Start the application
if __name__ == '__main__':
    app.run()

```


### Early window expiration with triggers

To expire windows before their natural expiration time based on custom conditions, you can pass `before_update` or `after_update` callbacks to `.tumbling_window()` and `.hopping_window()` methods.

This is useful when you want to emit results as soon as certain conditions are met, rather than waiting for the window to close naturally.

**How it works**:

- The `before_update` callback is invoked before the window aggregation is updated with a new value.
- The `after_update` callback is invoked after the window aggregation has been updated with a new value.
- Both callbacks receive: `aggregated` (current or updated aggregated value), `value` (incoming value), `key`, `timestamp`, and `headers`.
- For `collect()` operations without aggregation, `aggregated` contains the list of collected values.
- If either callback returns `True`, the window is immediately expired and emitted downstream.
- The window metadata is deleted from state, but collected values (if using `.collect()`) remain until natural expiration.
- This means a triggered window can be "resurrected" if new data arrives within its time range - a new window will be created with the previously collected values still present.

**Example with after_update**:

```python
from typing import Any

from datetime import timedelta
from quixstreams import Application

app = Application(...)
sdf = app.dataframe(...)


def trigger_on_threshold(
    aggregated: int, value: Any, key: Any, timestamp: int, headers: Any
) -> bool:
    """
    Expire the window early when the sum exceeds 1000.
    """
    return aggregated > 1000


# Define a 1-hour tumbling window with early expiration trigger
sdf = (
    sdf.tumbling_window(timedelta(hours=1), after_update=trigger_on_threshold)
    .sum()
    .final()
)

# Start the application
if __name__ == '__main__':
    app.run()

```

**Example with before_update**:

```python
def trigger_before_large_value(
    aggregated: int, value: Any, key: Any, timestamp: int, headers: Any
) -> bool:
    """
    Expire the window before adding a value if it would make the sum too large.
    """
    return (aggregated + value) > 1000


sdf = (
    sdf.tumbling_window(timedelta(hours=1), before_update=trigger_before_large_value)
    .sum()
    .final()
)
```


## Emitting results

Quix Streams supports 2 modes of emitting results for time windows:

- For each processed message in the given time window
- Only once, after the time window is closed


### Emitting updates for each message

To emit results for each processed message in the stream, use the following API:

```python
from datetime import timedelta
from quixstreams import Application
from quixstreams.dataframe.windows import Sum

app = Application(...)
sdf = app.dataframe(...)

# Calculate a sum of values over a window of 10 seconds 
# and use .current() to emit results immediately
sdf = sdf.tumbling_window(timedelta(seconds=10)).agg(value=Sum()).current()

# Results:
# -> Timestamp=100, value=1 -> emit {"start": 0, "end": 10000, "value": 1} 
# -> Timestamp=101, value=1 -> emit {"start": 0, "end": 10000, "value": 2} 
# -> Timestamp=102, value=1 -> emit {"start": 0, "end": 10000, "value": 3} 
```

`.current()` method instructs the window to return the aggregated result immediately after the message is processed, but the results themselves are not guaranteed to be final for the given interval.

The same window may receive another update in the future, and a new value with the same interval will be emitted.

`current()` mode can be used to react on changes quickly because the application doesn't need to wait until the window is closed. 
But you will likely get duplicated values for each window interval.

### Emitting after the window is closed 

Here is how to emit results only once for each window interval after it's closed:

```python
from datetime import timedelta
from quixstreams import Application
from quixstreams.dataframe.windows import Sum

app = Application(...)
sdf = app.dataframe(...)

# Calculate a sum of values over a window of 10 seconds 
# and use .final() to emit results only when the window is complete
sdf = sdf.tumbling_window(timedelta(seconds=10)).agg(value=Sum()).final()

# Results:
# -> Timestamp=100, value=1   -> emit nothing (the window is not closed yet) 
# -> Timestamp=101, value=1   -> emit nothing (the window is not closed yet) 
# -> Timestamp=10001, value=1 -> emit {"start": 0, "end": 10000, "value": 2}, because the time has progressed beyond the window end. 
```

`.final()` mode makes the window wait until the watermark of the topic partition passes the window end (plus the grace period) before emitting.
See [How windows are closed](#how-windows-are-closed) for more details.

Emitting final results provides unique and complete values per window interval, but it adds some latency.
Also, specifying a grace period using `grace_ms` will increase the latency, because the window now needs to wait for potential out-of-order events.

You can use `final()` mode when some latency is allowed, but the emitted results must be complete and unique.

## How windows are closed

Windows are closed by **watermarks**. 
A watermark is a timestamp that tells that no more events with lower timestamps are expected.  
When the watermark passes the end of the window plus its grace period, the window is closed, and its final result is emitted.

Each topic partition has its own watermark, and the application re-evaluates the watermarks on a timer (once per second by default, see `watermarking_interval`).

**How the watermark is determined:**

- For a partition of an input topic, the watermark is the highest event timestamp read from this partition so far.  
  It never depends on the other partitions: a partition without data does not delay the windows of the other partitions.
- After `StreamingDataFrame.group_by()`, each partition of the repartition topic receives records from all partitions of the input topic.  
  The application reads each input partition in long runs, so the records of one input partition may be far ahead in time of the records another input partition is yet to send.  
  To keep the windows open until all of these records arrive, each input partition writes its watermark into the repartition topic right after the records it has produced, and the watermark after `group_by()` is the **minimum** across the watermarks of all input partitions.  
  The timestamps of the records in the repartition topic do not move the watermark.
- When StreamingDataFrames are concatenated or joined, the watermark is the minimum across the partitions with the same number of the topics processed together.

!!! warning

    Always call `StreamingDataFrame.set_timestamp()` **before** `StreamingDataFrame.group_by()`.  
    
    If the timestamps are changed after `group_by()`, the watermarks of the input partitions do not describe them anymore. 
    In this case the application falls back to the timestamps observed in the repartition topic, and the records of the slower input partitions may be treated as late.

### Idle partitions

A partition that has been read to the end and has received nothing new for `watermarking_idle_timeout` seconds (30 seconds by default) is considered **idle**.  
Idle partitions do not hold back the watermarks that depend on them, i.e. the watermarks after `group_by()` and the watermarks of the concatenated or joined topics.

A partition with unread messages is never idle, no matter how long it waits for its turn to be processed.

When an idle partition receives new data, it becomes active again. 
The events with timestamps below the already advanced watermark are treated as late.

### Closing windows when the data stops

The event time cannot advance without new events, so the last windows would stay open when the data stops flowing.  
The `watermarking_idle_advance` parameter of the `Application` controls what happens when all partitions the watermark depends on are idle:

- `"tick"` (default) - the watermark advances with the wall-clock time, starting from its last value. The last windows get closed as if the time in the stream kept going.  
  The events that arrive later with the timestamps below the watermark are treated as late.
- `"hold"` - the watermark stays where it is until new data arrives, and the last windows remain open.

```python
from quixstreams import Application

app = Application(
    broker_address="localhost:9092",
    # How often the watermarks are re-evaluated
    watermarking_interval=1.0,
    # For how long a partition must have nothing to read to be considered idle
    watermarking_idle_timeout=30.0,
    # What to do when all partitions the watermark depends on are idle
    watermarking_idle_advance="tick",
)
```


## Transforming the result of a windowed aggregation
Windowed aggregations return aggregated results in the following format/schema:

```python
{"start": <window start ms>, "end": <window end ms>, <aggregated result column>: <aggregated value>}
```

Since it is rather generic, you may need to transform it into your own schema.  
Here is how you can do that:
 
```python
from datetime import timedelta
from quixstreams import Application
from quixstreams.dataframe.windows import Count

app = Application(...)
sdf = app.dataframe(...)

sdf = (
    # Define a tumbling window of 10 minutes
    sdf.tumbling_window(timedelta(minutes=10))
    # Specify the "count" aggregation function
    .agg(count=Count())
    # Emit results only for closed windows
    .final()
)

# Input format:
# {"start": <window start ms>, "end": <window end ms>, "count": <aggregated value>
sdf = sdf.apply(
    lambda value: {
        "count": value["count"], 
        "window": (value["start"], value["end"]),
    }
)
# Output format:
# {"count": <aggregated value>, "window": (<window start ms>, <window end ms>)}
```


### Message headers of the aggregation results

Currently, windowed aggregations do not store the original headers of the messages.  
The results of the windowed aggregations will have headers set to `None`.  

You may set messages headers by using the `StreamingDataFrame.set_headers()` API, as 
described in [the "Updating Kafka Headers" section](./processing.md#updating-kafka-headers).


## Implementation Details

Here are some general concepts about how windowed aggregations are implemented in Quix Streams:

- Only time-based windows are supported. 
- Every window is grouped by the current Kafka message key.
- Messages with `None` key will be ignored.
- The minimal window unit is a **millisecond**. More fine-grained values (e.g. microseconds) will be rounded towards the closest millisecond number.

## Operational Notes
### How Windows are Stored in State

Each window in a `StreamingDataFrame` creates its own state store. 
This state store will keep the aggregations for each window interval according to the
window specification.

The state store name is auto-generated by default using the following window attributes:

- Window type: `"tumbling"` or `"hopping"`
- Window parameters: `duration_ms` and `step_ms`

E.g. a store name for a hopping window of 30 seconds with a 5 second step will be `hopping_window_30000_5000`.

### Updating Window Definitions

Windowed aggregations are stored as aggregates with start and end timestamps for each window interval.

When you change the definition of the window (e.g. its size), the data in the store will most likely become invalid and should not be re-used.

Quix Streams handles some of the situations, like:

- Updating window type (e.g. from tumbling to hopping)
- Updating window period or step 
- Adding/Removing/Updating an aggregation function (except `Reduce()`)

Updating the window type and parameters will change the name of the underlying state store, and the new window definition will use a different one.

Updating an aggregation parameter will change the aggregation state key and reset the modified aggregation state, other aggregations are not impacted.

But in some cases, these measures are not enough. For example, updating a code used in `Reduce()` will not change the store name, but the data can still become inconsistent.

In this case, you may need to update the `consumer_group` passed to the `Application` class. It will re-create all the state stores from scratch.
