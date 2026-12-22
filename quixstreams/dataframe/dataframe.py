from __future__ import annotations

import contextvars
import functools
import itertools
import operator
import pprint
import typing
import warnings
from datetime import timedelta
from operator import attrgetter
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Literal,
    Optional,
    Tuple,
    TypeVar,
    Union,
    cast,
    overload,
)

from quixstreams.context import (
    message_context,
    set_message_context,
)
from quixstreams.core.stream import (
    ApplyCallback,
    ApplyExpandedCallback,
    ApplyWithMetadataCallback,
    ApplyWithMetadataExpandedCallback,
    FilterCallback,
    FilterWithMetadataCallback,
    Stream,
    UpdateCallback,
    UpdateWithMetadataCallback,
    VoidExecutor,
)
from quixstreams.core.stream.exceptions import InvalidOperation
from quixstreams.models import (
    HeadersTuples,
    MessageContext,
    Row,
    Topic,
    TopicManager,
)
from quixstreams.models.serializers import DeserializerType, SerializerType
from quixstreams.models.types import HeadersMapping
from quixstreams.sinks import BaseSink
from quixstreams.state.base import State
from quixstreams.state.manager import StoreTypes
from quixstreams.utils.printing import (
    DEFAULT_COLUMN_NAME,
    DEFAULT_LIVE,
    DEFAULT_LIVE_SLOWDOWN,
)
from quixstreams.utils.stream_id import stream_id_from_strings

from .joins import AsOfJoin, AsOfJoinHow, IntervalJoin, IntervalJoinHow, OnOverlap
from .joins.lookups import BaseField, BaseLookup, LookupBuffer
from .joins.lookups.buffer_node import BufferTransformFunction
from .registry import DataFrameRegistry
from .repartition import Repartition
from .series import StreamingSeries
from .utils import ensure_milliseconds
from .windows import (
    HoppingCountWindowDefinition,
    HoppingTimeWindowDefinition,
    SessionWindowDefinition,
    SlidingCountWindowDefinition,
    SlidingTimeWindowDefinition,
    TumblingCountWindowDefinition,
    TumblingTimeWindowDefinition,
)
from .windows.base import (
    WindowAfterUpdateCallback,
    WindowBeforeUpdateCallback,
    WindowOnLateCallback,
)

if typing.TYPE_CHECKING:
    from quixstreams.processing import ProcessingContext

T = TypeVar("T")

ApplyCallbackStateful = Callable[[Any, State], Any]
ApplyWithMetadataCallbackStateful = Callable[[Any, Any, int, Any, State], Any]
UpdateCallbackStateful = Callable[[Any, State], None]
UpdateWithMetadataCallbackStateful = Callable[[Any, Any, int, Any, State], None]
FilterCallbackStateful = Callable[[Any, State], bool]
FilterWithMetadataCallbackStateful = Callable[[Any, Any, int, Any, State], bool]


class StreamingDataFrame:
    """
    `StreamingDataFrame` is the main object you will use for ETL work.

    Typically created with an `app = quixstreams.app.Application()` instance,
    via `sdf = app.dataframe()`.


    What it Does:

    - Builds a data processing pipeline, declaratively (not executed immediately)
    - Executes this pipeline on inputs at runtime (Kafka message values)
    - Provides functions/interface similar to Pandas Dataframes/Series
    - Enables stateful processing (and manages everything related to it)


    How to Use:

    Define various operations while continuously reassigning to itself (or new fields).

    These operations will generally transform your data, access/update state, or produce
    to kafka topics.

    We recommend your data structure to be "columnar" (aka a dict/JSON) in nature so
    that it works with the entire interface, but simple types like `ints`, `str`, etc.
    are also supported.

    See the various methods and classes for more specifics, or for a deep dive into
    usage, see `streamingdataframe.md` under the `docs/` folder.

    >***NOTE:*** column referencing like `sdf["a_column"]` and various methods often
        create other object types (typically `quixstreams.dataframe.StreamingSeries`),
        which is expected; type hinting should alert you to any issues should you
        attempt invalid operations with said objects (however, we cannot infer whether
        an operation is valid with respect to your data!).


    Example Snippet:

    ```python
    sdf = StreamingDataFrame()
    sdf = sdf.apply(a_func)
    sdf = sdf.filter(another_func)
    sdf = sdf.to_topic(topic_obj)
    ```
    """

    def __init__(
        self,
        *topics: Topic,
        topic_manager: TopicManager,
        registry: DataFrameRegistry,
        processing_context: ProcessingContext,
        stream: Optional[Stream] = None,
        stream_id: Optional[str] = None,
    ):
        if not topics:
            raise ValueError("At least one Topic must be passed")

        # Implicitly deduplicate Topic objects into a tuple and sort them by name
        self._topics: tuple[Topic, ...] = tuple(
            sorted({t.name: t for t in topics}.values(), key=attrgetter("name"))
        )

        self._stream: Stream = stream or Stream()
        self._stream_id: str = stream_id or topic_manager.stream_id_from_topics(
            self.topics
        )
        self._topic_manager = topic_manager
        self._registry = registry
        self._processing_context = processing_context
        self._producer = processing_context.producer
        self._registry.register_stream_id(
            stream_id=self.stream_id, topic_names=[t.name for t in self._topics]
        )

    @property
    def processing_context(self) -> ProcessingContext:
        return self._processing_context

    @property
    def stream(self) -> Stream:
        return self._stream

    @property
    def stream_id(self) -> str:
        """
        An identifier of the data stream this StreamingDataFrame
        manipulates in the application.

        It is used as a common prefix for state stores and group-by topics.
        A new `stream_id` is set when StreamingDataFrames are merged via `.merge()`
        or grouped via `.group_by()`.

        StreamingDataFrames with different `stream_id` cannot access the same state stores.

        By default, a topic name or a combination of topic names are used as `stream_id`.
        """
        return self._stream_id

    @property
    def topics(self) -> tuple[Topic, ...]:
        return self._topics

    @overload
    def apply(
        self,
        func: Union[ApplyCallback, ApplyExpandedCallback],
        *,
        stateful: Literal[False] = False,
        expand: Union[Literal[False], Literal[True]] = False,
        metadata: Literal[False] = False,
    ) -> "StreamingDataFrame": ...

    @overload
    def apply(
        self,
        func: ApplyCallbackStateful,
        *,
        stateful: Literal[True],
        expand: Union[Literal[False], Literal[True]] = False,
        metadata: Literal[False] = False,
    ) -> "StreamingDataFrame": ...

    @overload
    def apply(
        self,
        func: Union[ApplyWithMetadataCallback, ApplyWithMetadataExpandedCallback],
        *,
        stateful: Literal[False] = False,
        expand: Union[Literal[False], Literal[True]] = False,
        metadata: Literal[True],
    ) -> "StreamingDataFrame": ...

    @overload
    def apply(
        self,
        func: ApplyWithMetadataCallbackStateful,
        *,
        stateful: Literal[True],
        expand: Union[Literal[False], Literal[True]] = False,
        metadata: Literal[True],
    ) -> "StreamingDataFrame": ...

    def apply(
        self,
        func: Union[
            ApplyCallback,
            ApplyExpandedCallback,
            ApplyCallbackStateful,
            ApplyWithMetadataCallback,
            ApplyWithMetadataExpandedCallback,
            ApplyWithMetadataCallbackStateful,
        ],
        *,
        stateful: bool = False,
        expand: bool = False,
        metadata: bool = False,
    ) -> "StreamingDataFrame":
        """
        Apply a function to transform the value and return a new value.

        The result will be passed downstream as an input value.


        Example Snippet:

        ```python
        # This stores a string in state and capitalizes every column with a string value.
        # A second apply then keeps only the string value columns (shows non-stateful).
        def func(d: dict, state: State):
            value = d["store_field"]
            if value != state.get("my_store_key"):
                state.set("my_store_key") = value
            return {k: v.upper() if isinstance(v, str) else v for k, v in d.items()}

        sdf = StreamingDataFrame()
        sdf = sdf.apply(func, stateful=True)
        sdf = sdf.apply(lambda d: {k: v for k,v in d.items() if isinstance(v, str)})

        ```

        :param func: a function to apply
        :param stateful: if `True`, the function will be provided with a second argument
            of type `State` to perform stateful operations.
        :param expand: if True, expand the returned iterable into individual values
            downstream. If returned value is not iterable, `TypeError` will be raised.
            Default - `False`.
        :param metadata: if True, the callback will receive key, timestamp and headers
            along with the value.
            Default - `False`.
        """
        if stateful:
            self.register_store()
            # Force the callback to accept metadata
            if metadata:
                with_metadata_func = cast(ApplyWithMetadataCallbackStateful, func)
            else:
                with_metadata_func = _as_metadata_func(
                    cast(ApplyCallbackStateful, func)
                )

            stateful_func = _as_stateful(with_metadata_func, self)
            stream = self.stream.add_apply(stateful_func, expand=expand, metadata=True)  # type: ignore[call-overload]
        else:
            stream = self.stream.add_apply(
                cast(Union[ApplyCallback, ApplyWithMetadataCallback], func),
                expand=expand,
                metadata=metadata,
            )  # type: ignore[call-overload]
        return self.__dataframe_clone__(stream=stream)

    @overload
    def update(
        self,
        func: UpdateCallback,
        *,
        stateful: Literal[False] = False,
        metadata: Literal[False] = False,
    ) -> "StreamingDataFrame": ...

    @overload
    def update(
        self,
        func: UpdateCallbackStateful,
        *,
        stateful: Literal[True],
        metadata: Literal[False] = False,
    ) -> "StreamingDataFrame": ...

    @overload
    def update(
        self,
        func: UpdateWithMetadataCallback,
        *,
        stateful: Literal[False] = False,
        metadata: Literal[True],
    ) -> "StreamingDataFrame": ...

    @overload
    def update(
        self,
        func: UpdateWithMetadataCallbackStateful,
        *,
        stateful: Literal[True],
        metadata: Literal[True],
    ) -> "StreamingDataFrame": ...

    def update(
        self,
        func: Union[
            UpdateCallback,
            UpdateCallbackStateful,
            UpdateWithMetadataCallback,
            UpdateWithMetadataCallbackStateful,
        ],
        *,
        stateful: bool = False,
        metadata: bool = False,
    ) -> "StreamingDataFrame":
        """
        Apply a function to mutate value in-place or to perform a side effect
        (e.g., printing a value to the console).

        The result of the function will be ignored, and the original value will be
        passed downstream.

        This operation occurs in-place, meaning reassignment is entirely OPTIONAL: the
        original `StreamingDataFrame` is returned for chaining (`sdf.update().print()`).


        Example Snippet:

        ```python
        # Stores a value and mutates a list by appending a new item to it.
        # Also prints to console.

        def func(values: list, state: State):
            value = values[0]
            if value != state.get("my_store_key"):
                state.set("my_store_key") = value
            values.append("new_item")

        sdf = StreamingDataFrame()
        sdf = sdf.update(func, stateful=True)
        # does not require reassigning
        sdf.update(lambda v: v.append(1))
        ```

        :param func: function to update value
        :param stateful: if `True`, the function will be provided with a second argument
            of type `State` to perform stateful operations.
        :param metadata: if True, the callback will receive key, timestamp and headers
            along with the value.
            Default - `False`.
        :return: the updated StreamingDataFrame instance (reassignment NOT required).
        """
        if stateful:
            self.register_store()
            # Force the callback to accept metadata
            if metadata:
                with_metadata_func = cast(UpdateWithMetadataCallbackStateful, func)
            else:
                with_metadata_func = _as_metadata_func(
                    cast(UpdateCallbackStateful, func)
                )

            stateful_func = _as_stateful(with_metadata_func, self)
            return self._add_update(stateful_func, metadata=True)
        else:
            return self._add_update(
                cast(Union[UpdateCallback, UpdateWithMetadataCallback], func),
                metadata=metadata,
            )

    @overload
    def filter(
        self,
        func: FilterCallback,
        *,
        stateful: Literal[False] = False,
        metadata: Literal[False] = False,
    ) -> "StreamingDataFrame": ...

    @overload
    def filter(
        self,
        func: FilterCallbackStateful,
        *,
        stateful: Literal[True],
        metadata: Literal[False] = False,
    ) -> "StreamingDataFrame": ...

    @overload
    def filter(
        self,
        func: FilterWithMetadataCallback,
        *,
        stateful: Literal[False] = False,
        metadata: Literal[True],
    ) -> "StreamingDataFrame": ...

    @overload
    def filter(
        self,
        func: FilterWithMetadataCallbackStateful,
        *,
        stateful: Literal[True],
        metadata: Literal[True],
    ) -> "StreamingDataFrame": ...

    def filter(
        self,
        func: Union[
            FilterCallback,
            FilterCallbackStateful,
            FilterWithMetadataCallback,
            FilterWithMetadataCallbackStateful,
        ],
        *,
        stateful: bool = False,
        metadata: bool = False,
    ) -> "StreamingDataFrame":
        """
        Filter value using provided function.

        If the function returns True-like value, the original value will be
        passed downstream.

        Example Snippet:

        ```python
        # Stores a value and allows further processing only if the value is greater than
        # what was previously stored.

        def func(d: dict, state: State):
            value = d["my_value"]
            if value > state.get("my_store_key"):
                state.set("my_store_key") = value
                return True
            return False

        sdf = StreamingDataFrame()
        sdf = sdf.filter(func, stateful=True)
        ```


        :param func: function to filter value
        :param stateful: if `True`, the function will be provided with second argument
            of type `State` to perform stateful operations.
        :param metadata: if True, the callback will receive key, timestamp and headers
            along with the value.
            Default - `False`.
        """

        if stateful:
            self.register_store()
            # Force the callback to accept metadata
            if metadata:
                with_metadata_func = cast(FilterWithMetadataCallbackStateful, func)
            else:
                with_metadata_func = _as_metadata_func(
                    cast(FilterCallbackStateful, func)
                )

            stateful_func = _as_stateful(with_metadata_func, self)
            stream = self.stream.add_filter(stateful_func, metadata=True)
        else:
            stream = self.stream.add_filter(  # type: ignore[call-overload]
                cast(Union[FilterCallback, FilterWithMetadataCallback], func),
                metadata=metadata,
            )
        return self.__dataframe_clone__(stream=stream)

    @overload
    def group_by(
        self,
        key: str,
        name: Optional[str] = ...,
        value_deserializer: DeserializerType = ...,
        key_deserializer: DeserializerType = ...,
        value_serializer: SerializerType = ...,
        key_serializer: SerializerType = ...,
        *,
        repartition: None = ...,
    ) -> "StreamingDataFrame": ...

    @overload
    def group_by(
        self,
        key: Callable[[Any], Any],
        name: str,
        value_deserializer: DeserializerType = ...,
        key_deserializer: DeserializerType = ...,
        value_serializer: SerializerType = ...,
        key_serializer: SerializerType = ...,
        *,
        repartition: None = ...,
    ) -> "StreamingDataFrame": ...

    @overload
    def group_by(
        self,
        key: Union[str, Callable[[Any], Any]],
        name: None = ...,
        value_deserializer: DeserializerType = ...,
        key_deserializer: DeserializerType = ...,
        value_serializer: SerializerType = ...,
        key_serializer: SerializerType = ...,
        *,
        repartition: Repartition,
    ) -> "StreamingDataFrame": ...

    def group_by(
        self,
        key: Union[str, Callable[[Any], Any]],
        name: Optional[str] = None,
        value_deserializer: DeserializerType = "json",
        key_deserializer: DeserializerType = "json",
        value_serializer: SerializerType = "json",
        key_serializer: SerializerType = "json",
        *,
        repartition: Optional[Repartition] = None,
    ) -> "StreamingDataFrame":
        """
        "Groups" messages by re-keying them via the provided group_by operation
        on their message values.

        This enables things like aggregations on messages with non-matching keys.

        You can provide a column name (uses the column's value) or a custom function
        to generate this new key.

        `.groupby()` can only be performed once per `StreamingDataFrame` instance.

        >**NOTE:** With a single partition, Quix normally changes keys in memory.
            Passing `repartition` always creates a Kafka topic, so recovery tracks
            progress in that topic even when an input is removed.

        >**NOTE:** By default, the repartition topic and the state stores of the
            grouped `StreamingDataFrame` are named after the topics the data comes from,
            so they change when another topic is concatenated to it. Pass
            `repartition=Repartition(name="by-site")` to name them independently of the source topics.

        Example Snippet:

        ```python
        # We have customer purchase events where the message key is the "store_id",
        # but we want to calculate sales per customer (by "customer_account_id").

        def func(d: dict, state: State):
            current_total = state.get("customer_sum", 0)
            new_total = current_total + d["customer_spent"]
            state.set("customer_sum", new_total)
            d["customer_total"] = new_total
            return d

        sdf = StreamingDataFrame()
        sdf = sdf.group_by("customer_account_id")
        sdf = sdf.apply(func, stateful=True)
        ```

        :param key: how the new key should be generated from the message value;
            requires a column name (string) or a callable that takes the message value.
        :param name: a name for the op (must be unique per group-by), required if `key`
            is a custom callable and no `repartition` is given.
        :param value_deserializer: a deserializer type for values; default - JSON
        :param key_deserializer: a deserializer type for keys; default - JSON
        :param value_serializer: a serializer type for values; default - JSON
        :param key_serializer: a serializer type for keys; default - JSON
        :param repartition: Explicit configuration for the repartition topic.
            Use instead of `name`. The topic is named
            `repartition__<consumer_group>--<repartition.name>`.

        :return: a clone with this operation added (assign to keep its effect).
        """
        if not key:
            raise ValueError('Parameter "key" cannot be empty')

        if repartition is not None and name is not None:
            raise ValueError('Specify either "name" or "repartition", not both')

        operation = repartition.name if repartition is not None else name
        if not operation and isinstance(key, str):
            operation = key

        if not operation:
            raise ValueError(
                'group_by requires "name" or "repartition" when "key" is a function'
            )

        # Generate a config for the new repartition topic based on the underlying topics
        repartition_config = self._topic_manager.derive_topic_config(self._topics)

        # Named groups need a stable offset source for changelog recovery,
        # even when only one partition would otherwise allow local re-keying.
        if repartition_config.num_partitions == 1 and repartition is None:
            return self._single_partition_groupby(operation, key)

        groupby_topic = self._topic_manager.repartition_topic(
            operation=operation,
            stream_id=None if repartition is not None else self.stream_id,
            config=repartition_config,
            key_serializer=key_serializer,
            value_serializer=value_serializer,
            key_deserializer=key_deserializer,
            value_deserializer=value_deserializer,
        )

        self.to_topic(topic=groupby_topic, key=self._groupby_key(key))
        # Filter the outputs of the original SDF
        # after sending data to the repartition topic
        self.filter(lambda _: False)

        groupby_sdf = self.__dataframe_clone__(groupby_topic)
        self._registry.register_groupby(source_sdf=self, new_sdf=groupby_sdf)
        return groupby_sdf

    def _single_partition_groupby(
        self, operation: str, key: Union[str, Callable[[Any], Any]]
    ) -> "StreamingDataFrame":
        if isinstance(key, str):

            def _callback(value, _, timestamp, headers):
                return value, value[key], timestamp, headers
        else:

            def _callback(value, _, timestamp, headers):
                return value, key(value), timestamp, headers

        stream = self.stream.add_transform(_callback, expand=False)

        groupby_sdf = self.__dataframe_clone__(
            stream=stream, stream_id=f"{self.stream_id}--groupby--{operation}"
        )
        self._registry.register_groupby(
            source_sdf=self, new_sdf=groupby_sdf, register_new_root=False
        )

        return groupby_sdf

    def contains(self, keys: Union[str, list[str]]) -> StreamingSeries:
        """
        Check if keys are present in the Row value.


        Example Snippet:

        ```python
        # Add new column 'has_column' which contains a boolean indicating
        # the presence of 'column_x' and `column_y`

        sdf = StreamingDataFrame()
        sdf['has_column_A'] = sdf.contains('column_a')
        sdf['has_column_X_Y'] = sdf.contains(['column_x', 'column_y'])
        ```

        :param keys: column names to check.
        :return: a Column object that evaluates to True if the keys are present
            or False otherwise.
        """
        if isinstance(keys, str):
            _keys = [keys]
        else:
            _keys = keys

        def callback(value, *_):
            return all(k in value for k in _keys)

        return StreamingSeries.from_apply_callback(callback, sdf_id=id(self))

    @overload
    def to_topic(
        self,
        topic: Topic,
        key: Optional[Callable[[Any], Any]] = None,
    ) -> "StreamingDataFrame": ...

    @overload
    def to_topic(
        self,
        topic: Callable[[Any, Any, int, Any], Topic],
        key: Optional[Callable[[Any], Any]] = None,
    ) -> "StreamingDataFrame": ...

    def to_topic(
        self,
        topic: Union[Topic, Callable[[Any, Any, int, Any], Topic]],
        key: Optional[Callable[[Any], Any]] = None,
    ) -> "StreamingDataFrame":
        """
        Produce current value to a topic. You can optionally specify a new key.

        This operation occurs in-place, meaning reassignment is entirely OPTIONAL: the
        original `StreamingDataFrame` is returned for chaining (`sdf.update().print()`).

        Example Snippet:

        ```python
        from quixstreams import Application

        # Produce to two different topics, changing the key for one of them.

        app = Application()
        input_topic = app.topic("input_x")
        output_topic_0 = app.topic("output_a")
        output_topic_1 = app.topic("output_b")

        sdf = app.dataframe(input_topic)
        sdf = sdf.to_topic(output_topic_0)
        # does not require reassigning
        sdf.to_topic(output_topic_1, key=lambda data: data["a_field"])

        # Dynamic topic selection based on message content
        def select_topic(value, key, timestamp, headers):
            if value.get("priority") == "high":
                return output_topic_0
            else:
                return output_topic_1

        sdf = sdf.to_topic(select_topic)
        ```

        :param topic: instance of `Topic` or a callable that returns a `Topic`.
            If a callable is provided, it will receive four arguments:
            value, key, timestamp, and headers of the current message.
            The callable must return a `Topic` object.
            **Important**: We recommend declaring all `Topic` instances before
            staring the application instead of creating them dynamically
            within the passed callback. Creating topics dynamically can lead
            to accidentally creating numerous topics and
            saturating the broker's partitions limits.
        :param key: a callable to generate a new message key, optional.
            If passed, the return type of this callable must be serializable
            by `key_serializer` defined for this Topic object.
            By default, the current message key will be used.
        :return: the updated StreamingDataFrame instance (reassignment NOT required).
        """
        if isinstance(topic, Topic):
            topic_callback = lambda value, orig_key, timestamp, headers: topic
        else:
            topic_callback = topic

        return self._add_update(
            lambda value, orig_key, timestamp, headers: self._produce(
                topic=topic_callback(value, orig_key, timestamp, headers),
                value=value,
                key=orig_key if key is None else key(value),
                timestamp=timestamp,
                headers=headers,
            ),
            metadata=True,
        )

    def set_timestamp(
        self, func: Callable[[Any, Any, int, Any], int]
    ) -> "StreamingDataFrame":
        """
        Set a new timestamp based on the current message value and its metadata.

        The new timestamp will be used in windowed aggregations and when producing
        messages to the output topics.

        The new timestamp must be in milliseconds to conform Kafka requirements.

        Example Snippet:

        ```python
        from quixstreams import Application


        app = Application()
        input_topic = app.topic("data")

        sdf = app.dataframe(input_topic)
        # Updating the record's timestamp based on the value
        sdf = sdf.set_timestamp(lambda value, key, timestamp, headers: value['new_timestamp'])
        ```

        :param func: callable accepting the current value, key, timestamp, and headers.
            It's expected to return a new timestamp as integer in milliseconds.
        :return: a new StreamingDataFrame instance
        """

        @functools.wraps(func)
        def _set_timestamp_callback(
            value: Any,
            key: Any,
            timestamp: int,
            headers: Any,
        ) -> Tuple[Any, Any, int, Any]:
            new_timestamp = func(value, key, timestamp, headers)
            return value, key, new_timestamp, headers

        stream = self.stream.add_transform(_set_timestamp_callback, expand=False)
        return self.__dataframe_clone__(stream=stream)

    def set_headers(
        self,
        func: Callable[
            [Any, Any, int, HeadersTuples],
            HeadersTuples,
        ],
    ) -> "StreamingDataFrame":
        """
        Set new message headers based on the current message value and metadata.

        The new headers will be used when producing messages to the output topics.

        The provided callback must accept value, key, timestamp, and headers,
        and return a new collection of (header, value) tuples.

        Example Snippet:

        ```python
        from quixstreams import Application


        app = Application()
        input_topic = app.topic("data")

        sdf = app.dataframe(input_topic)
        # Updating the record's headers based on the value and metadata
        sdf = sdf.set_headers(lambda value, key, timestamp, headers: [('id', value['id'])])
        ```

        :param func: callable accepting the current value, key, timestamp, and headers.
            It's expected to return a new set of headers
            as a collection of (header, value) tuples.
        :return: a new StreamingDataFrame instance
        """

        @functools.wraps(func)
        def _set_headers_callback(
            value: Any,
            key: Any,
            timestamp: int,
            headers: HeadersTuples,
        ) -> Tuple[Any, Any, int, HeadersTuples]:
            # Create a shallow copy of original headers to prevent potential mutations
            # of the same collection
            headers = list(headers) if headers else []
            new_headers = func(value, key, timestamp, headers)
            return value, key, timestamp, new_headers

        stream = self.stream.add_transform(func=_set_headers_callback, expand=False)
        return self.__dataframe_clone__(stream=stream)

    def print(
        self, pretty: bool = True, metadata: bool = False
    ) -> "StreamingDataFrame":
        """
        Print out the current message value (and optionally, the message metadata) to
        stdout (console) (like the built-in `print` function).

        Can also output a more dict-friendly format with `pretty=True`.

        This operation occurs in-place, meaning reassignment is entirely OPTIONAL: the
        original `StreamingDataFrame` is returned for chaining (`sdf.update().print()`).

        > NOTE: prints the current (edited) values, not the original values.

        Example Snippet:

        ```python
        from quixstreams import Application


        app = Application()
        input_topic = app.topic("data")

        sdf = app.dataframe(input_topic)
        sdf["edited_col"] = sdf["orig_col"] + "edited"
        # print the updated message value with the newly added column
        sdf.print()
        ```

        :param pretty: Whether to use "pprint" formatting, which uses new-lines and
            indents for easier console reading (but might be worse for log parsing).
        :param metadata: Whether to additionally print the key, timestamp, and headers
        :return: the updated StreamingDataFrame instance (reassignment NOT required).
        """
        print_args = ["value", "key", "timestamp", "headers"]
        if pretty:
            printer: Callable[[Any], None] = functools.partial(
                pprint.pprint, indent=2, sort_dicts=False
            )
        else:
            printer = print
        return self._add_update(
            lambda *args: printer({print_args[i]: args[i] for i in range(len(args))}),
            metadata=metadata,
        )

    def print_table(
        self,
        size: int = 5,
        title: Optional[str] = None,
        metadata: bool = True,
        timeout: float = 5.0,
        live: bool = DEFAULT_LIVE,
        live_slowdown: float = DEFAULT_LIVE_SLOWDOWN,
        columns: Optional[List[str]] = None,
        column_widths: Optional[dict[str, int]] = None,
    ) -> "StreamingDataFrame":
        """
        Print a table with the most recent records.

        This feature is experimental and subject to change in future releases.

        Creates a live table view that updates in real-time as new records are processed,
        showing the most recent N records in a formatted table. When metadata is enabled,
        the table includes message metadata columns (_key, _timestamp) along with the
        record values.

        The table automatically adjusts to show all available columns unless specific
        columns are requested. Missing values in any column are displayed as empty cells.
        Column widths adjust automatically to fit content unless explicitly specified.

        Note: Column overflow is not handled gracefully. If your data has many columns,
        the table may become unreadable. Use the `columns` parameter to specify which
        columns to display and/or `column_widths` to control column sizes for better
        visibility.

        Printing Behavior:
        - Interactive mode (terminal/console): The table refreshes in-place, with new
          rows appearing at the bottom and old rows being removed from the top when
          the table is full.
        - Non-interactive mode (output redirected to file): Collects records until
          either the table is full or the timeout is reached, then prints the complete
          table and starts collecting new records.

        Note: This works best in terminal environments. For Jupyter notebooks,
        consider using `print()` instead.

        Note: The last provided live value will be used for all print_table calls
        in the pipeline.

        Note: The last provided live_slowdown value will be used for all print_table calls
        in the pipeline.

        Example Snippet:

        ```python
        sdf = app.dataframe(topic)
        # Show last 5 records, update at most every 1 second
        sdf.print_table(size=5, title="Live Records", slowdown=1)
        ```

        This will produce a live-updating table like this:

        Live Records
        ┏━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━┳━━━━━┳━━━━━━━━━┳━━━━━━━┳━━━━━━━━━━┓
        ┃ _key       ┃ _timestamp ┃ active ┃ id  ┃ name    ┃ score ┃ status   ┃
        ┡━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━╇━━━━━╇━━━━━━━━━╇━━━━━━━╇━━━━━━━━━━┩
        │ b'53fe8e4' │ 1738685136 │ True   │ 876 │ Charlie │ 27.74 │ pending  │
        │ b'91bde51' │ 1738685137 │ True   │ 11  │         │       │ approved │
        │ b'6617dfe' │ 1738685138 │        │     │ David   │       │          │
        │ b'f47ac93' │ 1738685139 │        │ 133 │         │       │          │
        │ b'038e524' │ 1738685140 │ False  │     │         │       │          │
        └────────────┴────────────┴────────┴─────┴─────────┴───────┴──────────┘

        :param size: Maximum number of records to display in the table. Default: 5
        :param title: Optional title for the table
        :param metadata: Whether to include message metadata (_key, _timestamp) columns.
            Default: True
        :param timeout: Time in seconds to wait for table to fill up before printing
            an incomplete table. Only relevant for non-interactive environments
            (e.g. output redirected to a file). Default: 5.0
        :param live: Whether to print the table in real-time if possible.
            If real-time printing is not possible, the table will be printed
            in non-interactive mode. Default: True
        :param live_slowdown: Time in seconds to wait between live table updates.
            Increase this value if the table updates too quickly.
            Default: 0.5 seconds.
        :param columns: Optional list of columns to display. If not provided,
            all columns will be displayed. Pass empty list to display only metadata.
        :param column_widths: Optional dictionary mapping column names to their desired
            widths in characters. If not provided, column widths will be determined
            automatically based on content. Example: {"name": 20, "id": 10}
        """
        printer = self.processing_context.printer
        printer.configure_live(live, live_slowdown)

        if columns is not None:
            if metadata:
                columns = ["_key", "_timestamp", *columns]
            elif len(columns) == 0:
                warnings.warn(
                    "`columns` is an empty list and `metadata` is False. "
                    f"Table `{title}` will be empty."
                )

        table = printer.add_table(
            size=size,
            title=title,
            timeout=timeout,
            columns=columns,
            column_widths=column_widths,
        )

        def _add_row(value: Any, *_metadata: tuple[Any, int, HeadersTuples]) -> None:
            if not isinstance(value, dict):
                value = {DEFAULT_COLUMN_NAME: value}
            if metadata:
                value = dict(_key=_metadata[0], _timestamp=_metadata[1], **value)
            table.add_row(value)

        return self._add_update(_add_row, metadata=metadata)

    def compose(
        self,
        sink: Optional[VoidExecutor] = None,
    ) -> dict[str, VoidExecutor]:
        """

        Compose all functions of this StreamingDataFrame into one big closure.

        Closures are more performant than calling all the functions in the
        `StreamingDataFrame` one-by-one.

        Generally not required by users; the `quixstreams.app.Application` class will
        do this automatically.


        Example Snippet:

        ```python
        from quixstreams import Application
        sdf = app.dataframe()
        sdf = sdf.apply(apply_func)
        sdf = sdf.filter(filter_func)
        sdf = sdf.compose()

        result_0 = sdf({"my": "record"})
        result_1 = sdf({"other": "record"})
        ```

        :param sink: callable to accumulate the results of the execution, optional.
        :return: a function that accepts "value"
            and returns a result of StreamingDataFrame
        """
        return self._registry.compose_all(sink)

    def test(
        self,
        value: Any,
        key: Any = b"key",
        timestamp: int = 0,
        headers: Optional[Any] = None,
        ctx: Optional[MessageContext] = None,
        topic: Optional[Topic] = None,
    ) -> List[Any]:
        """
        A shorthand to test `StreamingDataFrame` with provided value
        and `MessageContext`.

        :param value: value to pass through `StreamingDataFrame`
        :param key: key to pass through `StreamingDataFrame`
        :param timestamp: timestamp to pass through `StreamingDataFrame`
        :param ctx: instance of `MessageContext`, optional.
            Provide it if the StreamingDataFrame instance calls `to_topic()`,
            has stateful functions or windows.
            Default - `None`.
        :param topic: optionally, a topic branch to test with

        :return: result of `StreamingDataFrame`
        """
        if not topic:
            if len(self.topics) > 1:
                raise ValueError("Topic must be provided for the multi-topic SDF")
            topic = self.topics[0]
        context = contextvars.copy_context()
        context.run(set_message_context, ctx)
        result = []
        composed = self.compose(
            sink=lambda value_, key_, timestamp_, headers_: result.append(
                (value_, key_, timestamp_, headers_)
            )
        )
        context.run(composed[topic.name], value, key, timestamp, headers)
        return result

    def tumbling_window(
        self,
        duration_ms: Union[int, timedelta],
        grace_ms: Union[int, timedelta] = 0,
        name: Optional[str] = None,
        on_late: Optional[WindowOnLateCallback] = None,
        before_update: Optional[WindowBeforeUpdateCallback] = None,
        after_update: Optional[WindowAfterUpdateCallback] = None,
    ) -> TumblingTimeWindowDefinition:
        """
        Create a time-based tumbling window transformation on this StreamingDataFrame.
        Tumbling windows divide time into fixed-sized, non-overlapping windows.

        They allow performing stateful aggregations like `sum`, `reduce`, etc.
        on top of the data and emit results downstream.

        Notes:

        - The timestamp of the aggregation result is set to the window start timestamp.
        - Every window is grouped by the current Kafka message key.
        - Messages with `None` key will be ignored.
        - The time windows always use the current event time.


        Example Snippet:

        ```python
        from quixstreams import Application
        import quixstreams.dataframe.windows.aggregations as agg

        app = Application()
        sdf = app.dataframe(...)

        sdf = (
            # Define a tumbling window of 60s and grace period of 10s
            sdf.tumbling_window(
                duration_ms=timedelta(seconds=60), grace_ms=timedelta(seconds=10.0)
            )

            # Specify the aggregation function
            .agg(value=agg.Sum())

            # Specify how the results should be emitted downstream.
            # "current()" will emit results as they come for each updated window,
            # possibly producing multiple messages per key-window pair
            # "final()" will emit windows only when they are closed and cannot
            # receive any updates anymore.
            .current()
        )
        ```

        :param duration_ms: The length of each window.
            Can be specified as either an `int` representing milliseconds or a
            `timedelta` object.
            >***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
            value.

        :param grace_ms: The grace period for data arrival.
            It allows late-arriving data (data arriving after the window
            has theoretically closed) to be included in the window.
            Can be specified as either an `int` representing milliseconds
            or as a `timedelta` object.
            >***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
            value.

        :param name: The unique identifier for the window. If not provided, it will be
            automatically generated based on the window's properties.

        :param on_late: an optional callback to react on late records in windows and
            to configure the logging of such events.
            If the callback returns `True`, the message about a late record will be logged
            (default behavior).
            Otherwise, no message will be logged.

        :param before_update: an optional callback to trigger early window expiration
            before the window is updated.
            The callback receives `aggregated` (current aggregated value or default/None),
            `value`, `key`, `timestamp`, and `headers`.
            If it returns `True`, the window will be expired immediately.
            Default - `None`.

        :param after_update: an optional callback to trigger early window expiration
            after the window is updated.
            The callback receives `aggregated` (updated aggregated value), `value`, `key`,
            `timestamp`, and `headers`.
            If it returns `True`, the window will be expired immediately.
            Default - `None`.

        :return: `TumblingTimeWindowDefinition` instance representing the tumbling window
            configuration.
            This object can be further configured with aggregation functions
            like `sum`, `count`, etc. applied to the StreamingDataFrame.

        """
        duration_ms = ensure_milliseconds(duration_ms)
        grace_ms = ensure_milliseconds(grace_ms)

        return TumblingTimeWindowDefinition(
            duration_ms=duration_ms,
            grace_ms=grace_ms,
            dataframe=self,
            name=name,
            on_late=on_late,
            before_update=before_update,
            after_update=after_update,
        )

    def tumbling_count_window(
        self, count: int, name: Optional[str] = None
    ) -> TumblingCountWindowDefinition:
        """
        Create a count-based tumbling window transformation on this StreamingDataFrame.
        Tumbling windows divide messages into fixed-batch, non-overlapping windows.
        They allow performing stateful aggregations like `sum`, `reduce`, etc.
        on top of the data and emit results downstream.
        Notes:
        - The start timestamp of the aggregation result is set to the earliest timestamp.
        - The end timestamp of the aggregation result is set to the latest timestamp.
        - Every window is grouped by the current Kafka message key.
        - Messages with `None` key will be ignored.


        Example Snippet:

        ```python
        from quixstreams import Application
        import quixstreams.dataframe.windows.aggregations as agg

        app = Application()
        sdf = app.dataframe(...)
        sdf = (
            # Define a tumbling window of 10 messages
            sdf.tumbling_count_window(count=10)
            # Specify the aggregation function
            .agg(value=agg.Sum())
            # Specify how the results should be emitted downstream.
            # "current()" will emit results as they come for each updated window,
            # possibly producing multiple messages per key-window pair
            # "final()" will emit windows only when they are closed and cannot
            # receive any updates anymore.
            .current()
        )
        ```
        :param count: The length of each window. The number of messages to include in the window.
        :param name: The unique identifier for the window. If not provided, it will be
            automatically generated based on the window's properties.
        :return: `TumblingCountWindowDefinition` instance representing the tumbling window
            configuration.
            This object can be further configured with aggregation functions
            like `sum`, `count`, etc. applied to the StreamingDataFrame.
        """
        return TumblingCountWindowDefinition(
            count=count,
            dataframe=self,
            name=name,
        )

    def hopping_window(
        self,
        duration_ms: Union[int, timedelta],
        step_ms: Union[int, timedelta],
        grace_ms: Union[int, timedelta] = 0,
        name: Optional[str] = None,
        on_late: Optional[WindowOnLateCallback] = None,
        before_update: Optional[WindowBeforeUpdateCallback] = None,
        after_update: Optional[WindowAfterUpdateCallback] = None,
    ) -> HoppingTimeWindowDefinition:
        """
        Create a time-based hopping window transformation on this StreamingDataFrame.
        Hopping windows divide the data stream into overlapping windows based on time.
        The overlap is controlled by the `step_ms` parameter.

        They allow performing stateful aggregations like `sum`, `reduce`, etc.
        on top of the data and emit results downstream.

        Notes:

        - The timestamp of the aggregation result is set to the window start timestamp.
        - Every window is grouped by the current Kafka message key.
        - Messages with `None` key will be ignored.
        - The time windows always use the current event time.


        Example Snippet:

        ```python
        from quixstreams import Application
        import quixstreams.dataframe.windows.aggregations as agg

        app = Application()
        sdf = app.dataframe(...)

        sdf = (
            # Define a hopping window of 60s with step 30s and grace period of 10s
            sdf.hopping_window(
                duration_ms=timedelta(seconds=60),
                step_ms=timedelta(seconds=30),
                grace_ms=timedelta(seconds=10)
            )

            # Specify the aggregation function
            .agg(value=agg.Sum())

            # Specify how the results should be emitted downstream.
            # "current()" will emit results as they come for each updated window,
            # possibly producing multiple messages per key-window pair
            # "final()" will emit windows only when they are closed and cannot
            # receive any updates anymore.
            .current()
        )
        ```

        :param duration_ms: The length of each window. It defines the time span for
            which each window aggregates data.
            Can be specified as either an `int` representing milliseconds
            or a `timedelta` object.
            >***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
            value.

        :param step_ms: The step size for the window.
            It determines how much each successive window moves forward in time.
            Can be specified as either an `int` representing milliseconds
            or a `timedelta` object.
            >***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
            value.

        :param grace_ms: The grace period for data arrival.
            It allows late-arriving data to be included in the window,
            even if it arrives after the window has theoretically moved forward.
            Can be specified as either an `int` representing milliseconds
            or a `timedelta` object.
            >***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
            value.

        :param name: The unique identifier for the window. If not provided, it will be
            automatically generated based on the window's properties.

        :param on_late: an optional callback to react on late records in windows and
            to configure the logging of such events.
            If the callback returns `True`, the message about a late record will be logged
            (default behavior).
            Otherwise, no message will be logged.

        :param before_update: an optional callback to trigger early window expiration
            before the window is updated.
            The callback receives `aggregated` (current aggregated value or default/None),
            `value`, `key`, `timestamp`, and `headers`.
            If it returns `True`, the window will be expired immediately.
            Default - `None`.

        :param after_update: an optional callback to trigger early window expiration
            after the window is updated.
            The callback receives `aggregated` (updated aggregated value), `value`, `key`,
            `timestamp`, and `headers`.
            If it returns `True`, the window will be expired immediately.
            Default - `None`.

        :return: `HoppingTimeWindowDefinition` instance representing the hopping
            window configuration.
            This object can be further configured with aggregation functions
            like `sum`, `count`, etc. and applied to the StreamingDataFrame.
        """

        duration_ms = ensure_milliseconds(duration_ms)
        step_ms = ensure_milliseconds(step_ms)
        grace_ms = ensure_milliseconds(grace_ms)

        return HoppingTimeWindowDefinition(
            duration_ms=duration_ms,
            grace_ms=grace_ms,
            step_ms=step_ms,
            dataframe=self,
            name=name,
            on_late=on_late,
            before_update=before_update,
            after_update=after_update,
        )

    def hopping_count_window(
        self, count: int, step: int, name: Optional[str] = None
    ) -> HoppingCountWindowDefinition:
        """
        Create a count-based hopping window transformation on this StreamingDataFrame.
        Hopping windows divide the data stream into overlapping windows.
        The overlap is controlled by the `step` parameter.
        They allow performing stateful aggregations like `sum`, `reduce`, etc.
        on top of the data and emit results downstream.
        Notes:
        - The start timestamp of the aggregation result is set to the earliest timestamp.
        - The end timestamp of the aggregation result is set to the latest timestamp.
        - Every window is grouped by the current Kafka message key.
        - Messages with `None` key will be ignored.


        Example Snippet:

        ```python
        from quixstreams import Application
        import quixstreams.dataframe.windows.aggregations as agg

        app = Application()
        sdf = app.dataframe(...)
        sdf = (
            # Define a hopping window of 10 messages with a step of 5 messages
            sdf.hopping_count_window(
                count=10,
                step=5,
            )
            # Specify the aggregation function
            .agg(value=agg.Sum())
            # Specify how the results should be emitted downstream.
            # "current()" will emit results as they come for each updated window,
            # possibly producing multiple messages per key-window pair
            # "final()" will emit windows only when they are closed and cannot
            # receive any updates anymore.
            .current()
        )
        ```
        :param count: The length of each window. The number of messages to include in the window.
        :param step: The step size for the window. It determines the number of messages between windows.
            A  sliding windows is the same as a hopping window with a step of 1 message.
        :param name: The unique identifier for the window. If not provided, it will be
            automatically generated based on the window's properties.
        :return: `HoppingCountWindowDefinition` instance representing the hopping
            window configuration.
            This object can be further configured with aggregation functions
            like `sum`, `count`, etc. and applied to the StreamingDataFrame.
        """
        return HoppingCountWindowDefinition(
            count=count,
            dataframe=self,
            step=step,
            name=name,
        )

    def sliding_window(
        self,
        duration_ms: Union[int, timedelta],
        grace_ms: Union[int, timedelta] = 0,
        name: Optional[str] = None,
        on_late: Optional[WindowOnLateCallback] = None,
    ) -> SlidingTimeWindowDefinition:
        """
        Create a time-based sliding window transformation on this StreamingDataFrame.
        Sliding windows continuously evaluate the stream with a fixed step of 1 ms
        allowing for overlapping, but not redundant windows of a fixed size.

        Sliding windows are similar to hopping windows with step_ms set to 1,
        but are siginificantly more perforant.

        They allow performing stateful aggregations like `sum`, `reduce`, etc.
        on top of the data and emit results downstream.

        Notes:

        - The timestamp of the aggregation result is set to the window start timestamp.
        - Every window is grouped by the current Kafka message key.
        - Messages with `None` key will be ignored.
        - The time windows always use the current event time.
        - Windows are inclusive on both the start end end time.
        - Every window contains a distinct aggregation.

        Example Snippet:

        ```python
        from quixstreams import Application
        import quixstreams.dataframe.windows.aggregations as agg

        app = Application()
        sdf = app.dataframe(...)

        sdf = (
            # Define a sliding window of 60s with a grace period of 10s
            sdf.sliding_window(
                duration_ms=timedelta(seconds=60),
                grace_ms=timedelta(seconds=10)
            )

            # Specify the aggregation function
            .agg(value=agg.Sum())

            # Specify how the results should be emitted downstream.
            # "current()" will emit results as they come for each updated window,
            # possibly producing multiple messages per key-window pair
            # "final()" will emit windows only when they are closed and cannot
            # receive any updates anymore.
            .current()
        )
        ```

        :param duration_ms: The length of each window.
            Can be specified as either an `int` representing milliseconds or a
            `timedelta` object.
            >***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
            value.

        :param grace_ms: The grace period for data arrival.
            It allows late-arriving data (data arriving after the window
            has theoretically closed) to be included in the window.
            Can be specified as either an `int` representing milliseconds
            or as a `timedelta` object.
            >***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
            value.

        :param name: The unique identifier for the window. If not provided, it will be
            automatically generated based on the window's properties.

        :param on_late: an optional callback to react on late records in windows and
            to configure the logging of such events.
            If the callback returns `True`, the message about a late record will be logged
            (default behavior).
            Otherwise, no message will be logged.

        :return: `SlidingTimeWindowDefinition` instance representing the sliding window
            configuration.
            This object can be further configured with aggregation functions
            like `sum`, `count`, etc. applied to the StreamingDataFrame.
        """

        duration_ms = ensure_milliseconds(duration_ms)
        grace_ms = ensure_milliseconds(grace_ms)

        return SlidingTimeWindowDefinition(
            duration_ms=duration_ms,
            grace_ms=grace_ms,
            dataframe=self,
            name=name,
            on_late=on_late,
        )

    def sliding_count_window(
        self, count: int, name: Optional[str] = None
    ) -> SlidingCountWindowDefinition:
        """
        Create a count-based sliding window transformation on this StreamingDataFrame.
        Sliding windows continuously evaluate the stream with a fixed step of 1 message
        allowing for overlapping, but not redundant windows of a fixed size.
        Sliding windows are similar to hopping windows with step set to 1.
        They allow performing stateful aggregations like `sum`, `reduce`, etc.
        on top of the data and emit results downstream.
        Notes:
        - The start timestamp of the aggregation result is set to the earliest timestamp.
        - The end timestamp of the aggregation result is set to the latest timestamp.
        - Every window is grouped by the current Kafka message key.
        - Messages with `None` key will be ignored.
        - Every window contains a distinct aggregation.


        Example Snippet:

        ```python
        from quixstreams import Application
        import quixstreams.dataframe.windows.aggregations as agg

        app = Application()
        sdf = app.dataframe(...)
        sdf = (
            # Define a sliding window of 10 messages
            sdf.sliding_count_window(count=10)
            # Specify the aggregation function
            .sum(value=agg.Sum())
            # Specify how the results should be emitted downstream.
            # "current()" will emit results as they come for each updated window,
            # possibly producing multiple messages per key-window pair
            # "final()" will emit windows only when they are closed and cannot
            # receive any updates anymore.
            .current()
        )
        ```
        :param count: The length of each window. The number of messages to include in the window.
        :param name: The unique identifier for the window. If not provided, it will be
            automatically generated based on the window's properties.
        :return: `SlidingCountWindowDefinition` instance representing the sliding window
            configuration.
            This object can be further configured with aggregation functions
            like `sum`, `count`, etc. applied to the StreamingDataFrame.
        """
        return SlidingCountWindowDefinition(
            count=count,
            dataframe=self,
            name=name,
        )

    def session_window(
        self,
        inactivity_gap_ms: Union[int, timedelta],
        grace_ms: Union[int, timedelta] = 0,
        name: Optional[str] = None,
        on_late: Optional[WindowOnLateCallback] = None,
    ) -> SessionWindowDefinition:
        """
        Create a session window transformation on this StreamingDataFrame.

        Session windows group events that are separated by no more than
        `inactivity_gap_ms`. A session starts with the first event and extends each
        time a new event arrives within the inactivity gap of the session's current
        boundary. The session closes once the watermark passes
        `last_event + 2 * inactivity_gap + grace`, the point at which no admissible
        out-of-order event can extend it any more.

        Unlike fixed-time windows, session windows have dynamic durations based on the
        actual events and their timing, making them ideal for user activity tracking,
        fraud detection, and other event-driven scenarios.

        They allow performing stateful aggregations like `sum`, `reduce`, etc.
        on top of the data and emit results downstream.

        Notes:

        - The timestamp of the aggregation result is set to the session start timestamp.
        - Every session is grouped by the current Kafka message key.
        - Messages with `None` key will be ignored.
        - Sessions always use the current event time.
        - Session `end` is **exclusive** (last event timestamp + 1), consistent with
          all other window types.
        - An event is late when `ts < watermark - inactivity_gap - grace`. With
          `grace_ms=0` (the default) there is still a full inactivity gap of
          out-of-order tolerance.
        - An out-of-order event within one gap of two open sessions **merges** them
          into one. All aggregations used with session windows must be mergeable
          (implement `BaseAggregator.merge()`). Non-mergeable aggregations raise
          `InvalidOperation` when the window is defined. `Reduce` requires a
          `merger=` argument.
        - With `closing_strategy="key"` (the default), a key that goes silent will
          never have its last open session emitted by `final()`. Use
          `closing_strategy="partition"` to close idle keys' sessions when other
          keys advance the partition watermark.

        Example Snippet:

        ```python
        from datetime import timedelta

        from quixstreams import Application
        import quixstreams.dataframe.windows.aggregations as agg

        app = Application()
        sdf = app.dataframe(...)

        sdf = sdf.session_window(
            # Maximum gap between two consecutive events of the same session
            inactivity_gap_ms=timedelta(seconds=30),
            grace_ms=timedelta(seconds=10)
        ).agg(
            # Specify the aggregation function
            value=agg.Sum()
        ).final()
        # "current()" emits the running session on every update (including after a
        # merge, where it supersedes two previously emitted sessions).
        # "final()" emits each session exactly once, when it is closed.
        ```

        :param inactivity_gap_ms: The maximum gap between two consecutive events of
            the same session. If no new event arrives within this interval of an
            existing session's boundary, the session closes.
            Can be specified as either an `int` representing milliseconds
            or a `timedelta` object.
            >***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
            value.

        :param grace_ms: Delays closing by this amount, giving late events extra time
            to arrive. An event is late only when its timestamp falls below
            `watermark - inactivity_gap - grace`. With the default of `0` there is
            still a full inactivity gap of out-of-order tolerance.
            Can be specified as either an `int` representing milliseconds
            or a `timedelta` object.
            >***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
            value.

        :param name: The unique identifier for the window. If not provided, it will be
            automatically generated based on the window's properties.

        :param on_late: an optional callback to react on late records in sessions and
            to configure the logging of such events.
            If the callback returns `True`, the message about a late record will be logged
            (default behavior).
            Otherwise, no message will be logged.

        :return: `SessionWindowDefinition` instance representing the session window
            configuration.
            This object can be further configured with aggregation functions
            like `sum`, `count`, etc. applied to the StreamingDataFrame.
        """
        inactivity_gap_ms = ensure_milliseconds(inactivity_gap_ms)
        grace_ms = ensure_milliseconds(grace_ms)

        return SessionWindowDefinition(
            inactivity_gap_ms=inactivity_gap_ms,
            grace_ms=grace_ms,
            dataframe=self,
            name=name,
            on_late=on_late,
        )

    def fill(self, *columns: str, **mapping: Any) -> "StreamingDataFrame":
        """
        Fill missing values in the message value with a constant value.

        This operation occurs in-place, meaning reassignment is entirely OPTIONAL: the
        original `StreamingDataFrame` is returned for chaining (`sdf.update().print()`).

        Example Snippets:

        Fill missing values for a single column with a None:
        ```python
        # This would transform {"x": 1} to {"x": 1, "y": None}
        sdf.fill("y")
        ```

        Fill missing values for multiple columns with a None:
        ```python
        # This would transform {"x": 1} to {"x": 1, "y": None, "z": None}
        sdf.fill("y", "z")
        ```

        Fill missing values in the value with a constant value using a dictionary:
        ```python
        # This would transform {"x": None} to {"x": 1, "y": 2}
        sdf.fill(x=1, y=2)
        ```

        Use a combination of positional and keyword arguments:
        ```python
        # This would transform {"y": None} to {"x": None, "y": 2}
        sdf.fill("x", y=2)
        ```

        :param columns: a list of column names as strings.
        :param mapping: a dictionary where keys are column names and values are the fill values.
        :return: the original `StreamingDataFrame` instance for chaining.
        """
        mapping = {**{column: None for column in columns}, **mapping}

        if not mapping:
            raise ValueError("No columns or mapping provided to fill().")

        def _fill(value: Any) -> Any:
            if not isinstance(value, dict):
                return value
            for column, fill_value in mapping.items():
                if value.get(column) is None:
                    value[column] = fill_value
            return value

        return self._add_update(_fill, metadata=False)

    def drop(
        self,
        columns: Union[str, List[str]],
        errors: Literal["ignore", "raise"] = "raise",
    ) -> "StreamingDataFrame":
        """
        Drop column(s) from the message value (value must support `del`, like a dict).

        This operation occurs in-place, meaning reassignment is entirely OPTIONAL: the
        original `StreamingDataFrame` is returned for chaining (`sdf.update().print()`).


        Example Snippet:

        ```python
        # Remove columns "x" and "y" from the value.
        # This would transform {"x": 1, "y": 2, "z": 3} to {"z": 3}

        sdf = StreamingDataFrame()
        sdf.drop(["x", "y"])
        ```

        :param columns: a single column name or a list of names, where names are `str`
        :param errors: If "ignore", suppress error and only existing labels are dropped.
            Default - `"raise"`.

        :return: a new StreamingDataFrame instance
        """
        if isinstance(columns, list):
            if not columns:
                return self
            if not all(isinstance(s, str) for s in columns):
                raise TypeError("column list must contain strings only")
        elif isinstance(columns, str):
            columns = [columns]
        else:
            raise TypeError(
                f"Expected a string or a list of strings, not {type(columns)}"
            )
        return self._add_update(
            lambda value: _drop(value, columns, ignore_missing=errors == "ignore"),
            metadata=False,
        )

    def sink(self, sink: BaseSink):
        """
        Sink the processed data to the specified destination.

        Internally, each processed record is added to a sink, and the sinks are
        flushed on each checkpoint.
        The offset will be committed only if all the sinks for all topic partitions
        are flushed successfully.

        Additionally, Sinks may signal the backpressure to the application
        (e.g., when the destination is rate-limited).
        When this happens, the application will pause the corresponding topic partition
        and resume again after the timeout.
        The backpressure handling and timeouts are defined by the specific sinks.

        Note: `sink()` is a terminal operation - it cannot receive any additional
        operations, but branches can still be generated from its originating SDF.

        """
        self._processing_context.sink_manager.register(sink)

        def _sink_callback(
            value: Any, key: Any, timestamp: int, headers: HeadersTuples
        ):
            ctx = message_context()
            sink.add(
                value=value,
                key=key,
                timestamp=timestamp,
                headers=headers,
                partition=ctx.partition,
                topic=ctx.topic,
                offset=ctx.offset,
            )

        # uses apply without returning to make this operation terminal
        self.apply(_sink_callback, metadata=True)

    def concat(self, other: "StreamingDataFrame") -> "StreamingDataFrame":
        """
        Concatenate two StreamingDataFrames together and return a new one.
        The transformations applied on this new StreamingDataFrame will update data
        from both origins.

        Use it to concatenate dataframes belonging to different topics as well as to merge the branches
        of the same original dataframe.

        If concatenated dataframes belong to different topics, the stateful operations
        on the new dataframe will create different state stores
        unrelated to the original dataframes and topics.
        The same is true for the repartition topics created by `.group_by()`.

        :param other: other StreamingDataFrame
        :return: a new StreamingDataFrame
        """

        merged_stream = self.stream.merge(other.stream)

        total_topics = {t.name for t in itertools.chain(self.topics, other.topics)}
        if len(total_topics) > 1:
            # Enable partition time alignment only when concatenated StreamingDataFrames
            # have different topics (they could be just branches)
            self._registry.require_time_alignment()
            return self.__dataframe_clone__(
                *self.topics, *other.topics, stream=merged_stream
            )
        else:
            # There's only one topic which means that branches are being concatenated.
            # However, branches may have different stream ids, so we generate a new one.
            merged_stream_id = stream_id_from_strings(self.stream_id, other.stream_id)
            return self.__dataframe_clone__(
                stream=merged_stream, stream_id=merged_stream_id
            )

    def join_asof(
        self,
        right: "StreamingDataFrame",
        how: AsOfJoinHow = "inner",
        on_merge: Union[OnOverlap, Callable[[Any, Any], Any]] = "raise",
        grace_ms: Union[int, timedelta] = timedelta(days=7),
        name: Optional[str] = None,
    ) -> "StreamingDataFrame":
        """
        Join the left dataframe with the records of the right dataframe with
        the same key whose timestamp is less than or equal to the left timestamp.
        This join is built with the enrichment use case in mind, where the left side
        represents some measurements and the right side is metadata.

        To be joined, the underlying topics of the dataframes must have the same number of partitions
        and use the same partitioner (all keys should be distributed across partitions using the same algorithm).

        Joining dataframes belonging to the same topics (aka "self-join") is not supported as of now.

        How it works:
            - Records from the right side get written to the state store without emitting any updates downstream.
            - Records on the left side query the right store for the values with the same **key** and the timestamp lower or equal to the record's timestamp.
              Left side emits data downstream.
            - If the match is found, the two records are merged together into a new one according to the `on_merge` logic.
            - The size of the right store is controlled by the "grace_ms":
              a newly added "right" record expires other values with the same key with timestamps below "<current timestamp> - <grace_ms>".

        :param right: a StreamingDataFrame to join with.

        :param how: the join strategy. Can be one of:
          - "inner" - emit the output for the left record only when the match is found (default)
          - "left" - emit the result for each left record even without matches on the right side
          Default - `"inner"`.

        :param on_merge: how to merge the matched records together assuming they are dictionaries:
            - "raise" - fail with an error if the same keys are found in both dictionaries
            - "keep-left" - prefer the keys from the left record.
            - "keep-right" - prefer the keys from the right record
            - callback - a callback in form "(<left>, <right>) -> <new record>" to merge the records manually.
              Use it to customize the merging logic or when one of the records is not a dictionary.
              WARNING: Custom merge functions must not mutate the input values as this will lead to
              inconsistencies in the state store. Always return a new object instead.

        :param grace_ms: how long to keep the right records in the store in event time.
            (the time is taken from the records' timestamps).
            It can be specified as either an `int` representing milliseconds or as a `timedelta` object.
            The records are expired per key when the new record gets added.
            Default - 7 days.

        :param name: The unique identifier of the underlying state store for the "right" dataframe.
            If not provided, it will be generated based on the underlying topic names.
            Provide a custom name if you need to join the same right dataframe multiple times
            within the application.

        Example:

        ```python
        from datetime import timedelta
        from quixstreams import Application

        app = Application()

        sdf_measurements = app.dataframe(app.topic("measurements"))
        sdf_metadata = app.dataframe(app.topic("metadata"))

        # Join records from the topic "measurements"
        # with the latest effective records from the topic "metadata"
        # using the "inner" join strategy and keeping the "metadata" records stored for 14 days in event time.
        sdf_joined = sdf_measurements.join_asof(sdf_metadata, how="inner", grace_ms=timedelta(days=14))
        ```

        """
        return AsOfJoin(
            how=how, on_merge=on_merge, grace_ms=grace_ms, store_name=name
        ).join(self, right)

    def join_interval(
        self,
        right: "StreamingDataFrame",
        how: IntervalJoinHow = "inner",
        on_merge: Union[OnOverlap, Callable[[Any, Any], Any]] = "raise",
        grace_ms: Union[int, timedelta] = timedelta(days=7),
        name: Optional[str] = None,
        backward_ms: Union[int, timedelta] = 0,
        forward_ms: Union[int, timedelta] = 0,
    ) -> "StreamingDataFrame":
        """
        Join the left dataframe with records from the right dataframe that fall within
        specified time intervals. This join is useful for matching records that occur
        within a specific time window of each other, rather than just the latest record.

        To be joined, the underlying topics of the dataframes must have the same number of partitions
        and use the same partitioner (all keys should be distributed across partitions using the same algorithm).

        Joining dataframes belonging to the same topics (aka "self-join") is not supported.

        Note:
            When both `backward_ms` and `forward_ms` are set to 0 (default), the join will only match
            records with exactly the same timestamp.

        How it works:
            - Records from both sides are stored in the state store
            - For each record on the left side:
              - Look for matching records on the right side that fall within the specified time interval
              - If matches are found, merge the records according to the `on_merge` logic
              - For inner joins, only emit if matches are found
              - For left joins, emit even without matches
            - For each record on the right side:
              - Look for matching records on the left side that fall within the specified time interval
              - Merge all matching records according to the `on_merge` logic

        :param right: a StreamingDataFrame to join with.

        :param how: the join strategy. Can be one of:
          - "inner" - emit the output for the left record only when the match is found (default)
          - "left" - emit the result for each left record even without matches on the right side
          - "right" - emit the result for each right record even without matches on the left side
          - "outer" - emit the output for both left and right records even without matches
          Default - `"inner"`.

        :param on_merge: how to merge the matched records together assuming they are dictionaries:
            - "raise" - fail with an error if the same keys are found in both dictionaries
            - "keep-left" - prefer the keys from the left record
            - "keep-right" - prefer the keys from the right record
            - callback - a callback in form "(<left>, <right>) -> <new record>" to merge the records manually.
              Use it to customize the merging logic or when one of the records is not a dictionary.
              WARNING: Custom merge functions must not mutate the input values as this will lead to
              unexpected exceptions or incorrect data in the joined stream. Always return a new object instead.

        :param grace_ms: how long to keep records in the store in event time.
            (the time is taken from the records' timestamps).
            It can be specified as either an `int` representing milliseconds or as a `timedelta` object.
            The records are expired per key when the new record gets added.
            Default - 7 days.

        :param name: The unique identifier of the underlying state store.
            If not provided, it will be generated based on the underlying topic names.
            Provide a custom name if you need to join the same right dataframe multiple times
            within the application.

        :param backward_ms: How far back in time to look for matches from the right side.
            Can be specified as either an `int` representing milliseconds or as a `timedelta` object.
            Must not be greater than `grace_ms`. Default - 0.

        :param forward_ms: How far forward in time to look for matches from the right side.
            Can be specified as either an `int` representing milliseconds or as a `timedelta` object.
            Default - 0.

        Example:

        ```python
        from datetime import timedelta
        from quixstreams import Application

        app = Application()

        sdf_measurements = app.dataframe(app.topic("measurements"))
        sdf_events = app.dataframe(app.topic("events"))

        # Join records from the topic "measurements"
        # with records from "events" that occur within a 5-minute window
        # before and after each measurement
        sdf_joined = sdf_measurements.join_interval(
            right=sdf_events,
            how="inner",
            on_merge="keep-left",
            grace_ms=timedelta(days=7),
            backward_ms=timedelta(minutes=5),
            forward_ms=timedelta(minutes=5)
        )
        ```
        """
        return IntervalJoin(
            how=how,
            on_merge=on_merge,
            grace_ms=grace_ms,
            store_name=name,
            backward_ms=backward_ms,
            forward_ms=forward_ms,
        ).join(self, right)

    def join_lookup(
        self,
        lookup: BaseLookup,
        fields: dict[str, BaseField],
        on: Optional[Union[str, Callable[[dict[str, Any], Any], str]]] = None,
        buffer: Optional[LookupBuffer] = None,
    ) -> "StreamingDataFrame":
        """
        Note: This is an experimental feature, and its API is likely to change in the future.
        Enrich the records in this StreamingDataFrame by performing a lookup join using a custom lookup strategy.

        This method allows you to enrich each record in the dataframe with additional data fetched from an external
        source, using a user-defined lookup strategy (subclass of BaseLookup) and a set of fields
        (subclasses of BaseField) that specify how to extract or map the enrichment data.

        Each record's value dictionary is updated in place with the enrichment data.

        Lookup implementation part of the standard quixstreams library:
            - `quixstreams.dataframe.joins.lookups.QuixConfigurationService`

        :param lookup: An instance of a subclass of BaseLookup that implements the enrichment logic.
        :param fields: A mapping of field names to the lookup Field objects specifying how to extract or map enrichment data.
        :param on: Specifies how to determine the target key for the lookup:
            - If a string, it is interpreted as the column name in the value dict to use as the lookup key.
            - If a callable, it should accept (value, key) and return the target key as a string.
            - If None (default), the message key is used as the lookup key.
        :param buffer: A `LookupBuffer` holding records whose lookup does not resolve
            yet, instead of enriching them with field defaults. Requires a state store
            and a periodic task, both registered here. If None (default), an unresolved
            record goes downstream immediately with its fields' defaults.

        :returns: The same StreamingDataFrame instance, with the lookup join
            applied in place. Both the buffered and the unbuffered path mutate
            this instance, so reassigning the result is optional.

        Example:

        ```python
        from quixstreams import Application
        from quixstreams.dataframe.joins.lookups import QuixConfigurationService, QuixConfigurationServiceField as Field

        app = Application()

        sdf = app.dataframe(app.topic("input"))
        lookup = QuixConfigurationService(app.topic("config"), config=app.config)

        fields = {
            "test": Field(type="test", default="test_default")
        }

        sdf = sdf.join_lookup(lookup, fields)
        ```
        """
        if callable(on):

            def _on(value: dict[str, Any], key: Any) -> str:
                return on(value, key)
        elif isinstance(on, str):

            def _on(value: dict[str, Any], key: Any) -> str:
                return value[on]
        else:

            def _on(value: dict[str, Any], key: Any) -> str:
                return key

        if buffer is not None:
            buffer.validate_fields(fields)
            buffer.validate_key_deserializers(self._topics)
            buffer.register_store(self)
            operator = buffer.callback(self, lookup, fields, _on)
            self._registry.register_periodic_task(operator.tick)
            self._stream = self._stream.add_function(BufferTransformFunction(operator))
            return self

        def _join(
            value: dict[str, Any], key: Any, timestamp: int, headers: HeadersMapping
        ):
            on_key = _on(value, key)
            lookup.join(fields, on_key, value, key, timestamp, headers)

        return self.update(_join, metadata=True)

    def _produce(
        self,
        topic: Topic,
        value: object,
        key: Any,
        timestamp: int,
        headers: Any,
    ):
        ctx = message_context()
        row = Row(
            value=value, key=key, timestamp=timestamp, context=ctx, headers=headers
        )
        self._producer.produce_row(row=row, topic=topic, key=key, timestamp=timestamp)

    def _add_update(
        self,
        func: Union[UpdateCallback, UpdateWithMetadataCallback],
        metadata: bool = False,
    ):
        self._stream = self._stream.add_update(func, metadata=metadata)  # type: ignore[call-overload]
        return self

    def register_store(
        self,
        store_type: Optional[StoreTypes] = None,
    ) -> None:
        """
        Register the default store for the current stream_id in StateStoreManager.

        :param store_type: optional store implementation override.
        """
        TopicManager.ensure_topics_copartitioned(*self._topics)

        # Generate a changelog topic config based on the underlying topics.
        changelog_topic_config = self._topic_manager.derive_topic_config(self._topics)

        self._processing_context.state_manager.register_store(
            stream_id=self.stream_id,
            store_type=store_type,
            changelog_config=changelog_topic_config,
        )

    def _groupby_key(
        self, key: Union[str, Callable[[Any], Any]]
    ) -> Callable[[Any], Any]:
        """
        Generate the underlying groupby key function based on users provided input.
        """
        if isinstance(key, str):
            return lambda row: row[key]
        elif callable(key):
            return lambda row: key(row)
        else:
            raise TypeError("group_by 'key' must be callable or string (column name)")

    def __dataframe_clone__(
        self,
        *topics: Topic,
        stream: Optional[Stream] = None,
        stream_id: Optional[str] = None,
    ) -> "StreamingDataFrame":
        """
        Clone the StreamingDataFrame with a new `stream`, `topics`,
        and optional `stream_id` parameters.


        :param topics: one or more `Topic` objects.
            Cannot be passed together with `stream_id`.
        :param stream: instance of `Stream`, optional.
        :param stream_id: a stream_id to be used for the cloned dataframe.
            Cannot be passed together with `*topics`.
        :return: a new `StreamingDataFrame`.
        """

        if topics and stream_id:
            raise ValueError('Cannot pass both "*topics" and "stream_id"')
        elif topics:
            stream_id = None
        else:
            topics = self._topics
            stream_id = stream_id or self._stream_id

        clone = self.__class__(
            *topics,
            stream=stream,
            stream_id=stream_id,
            processing_context=self._processing_context,
            topic_manager=self._topic_manager,
            registry=self._registry,
        )
        return clone

    def __setitem__(self, item_key: Any, item: Union["StreamingDataFrame", object]):
        if isinstance(item, self.__class__):
            # Update an item key with a result of another sdf.apply()
            diff = self.stream.diff(item.stream)
            other_sdf_composed = diff.compose_returning()
            self._add_update(
                lambda value, key, timestamp, headers: operator.setitem(
                    value,
                    item_key,
                    other_sdf_composed(value, key, timestamp, headers)[0],
                ),
                metadata=True,
            )
        elif isinstance(item, StreamingSeries):
            # Update an item key with a result of another series
            if id(self) != item.sdf_id:
                raise InvalidOperation(
                    "Column-setting operations must originate from target SDF; "
                    'ex: `sdf1["x"] = sdf1["y"] + 1`, NOT `sdf1["x"] = sdf2["y"] + 1` '
                )

            series_composed = item.compose_returning()
            self._add_update(
                lambda value, key, timestamp, headers: operator.setitem(
                    value, item_key, series_composed(value, key, timestamp, headers)[0]
                ),
                metadata=True,
            )
        else:
            # Update an item key with a constant
            self._add_update(lambda value: operator.setitem(value, item_key, item))

    @overload
    def __getitem__(self, item: str) -> StreamingSeries: ...

    @overload
    def __getitem__(
        self, item: Union[StreamingSeries, List[str], "StreamingDataFrame"]
    ) -> "StreamingDataFrame": ...

    def __getitem__(
        self, item: Union[str, List[str], StreamingSeries, "StreamingDataFrame"]
    ) -> Union["StreamingDataFrame", StreamingSeries]:
        if isinstance(item, StreamingSeries):
            # Filter SDF based on StreamingSeries
            series_composed = item.compose_returning()
            return self.filter(
                lambda value, key, timestamp, headers: series_composed(
                    value, key, timestamp, headers
                )[0],
                metadata=True,
            )
        elif isinstance(item, self.__class__):
            diff = self.stream.diff(item.stream)
            other_sdf_composed = diff.compose_returning()
            return self.filter(
                lambda value, key, timestamp, headers: other_sdf_composed(
                    value, key, timestamp, headers
                )[0],
                metadata=True,
            )
        elif isinstance(item, list):
            # Make a projection and filter keys from the dict
            return self.apply(lambda value: {k: value[k] for k in item})
        elif isinstance(item, str):
            # Create a StreamingSeries based on a column name
            return StreamingSeries(name=item, sdf_id=id(self))
        else:
            raise TypeError(f'Unsupported key type "{type(item)}"')

    def __bool__(self):
        raise InvalidOperation(
            f"Cannot assess truth level of a {self.__class__.__name__} "
            f"using 'bool()' or any operations that rely on it; "
            f"use '&' or '|' for logical and/or comparisons"
        )


def _drop(value: Dict, columns: List[str], ignore_missing: bool = False):
    """
    remove columns from the value, inplace
    :param value: a dict or something that supports `del`
    :param columns: a list of column names
    :param ignore_missing: if True, ignore missing columns
    """
    for column in columns:
        try:
            del value[column]
        except KeyError:
            if not ignore_missing:
                raise


def _as_metadata_func(
    func: Callable[[Any, State], T],
) -> Callable[[Any, Any, int, Any, State], T]:
    @functools.wraps(func)
    def wrapper(
        value: Any, _key: Any, _timestamp: int, _headers: Any, state: State
    ) -> Any:
        return func(value, state)

    return wrapper


def _as_stateful(
    func: Callable[[Any, Any, int, Any, State], T],
    sdf: StreamingDataFrame,
) -> Callable[[Any, Any, int, Any], T]:
    @functools.wraps(func)
    def wrapper(value: Any, key: Any, timestamp: int, headers: Any) -> Any:
        # Pass a State object with an interface limited to the key updates only
        # and prefix all the state keys by the message key. The record's
        # event-time timestamp is plumbed in so TTL-enabled stores can
        # stamp values and filter expired reads without changing the
        # public state.set/state.get signatures.
        state = sdf.processing_context.checkpoint.get_store_transaction(
            stream_id=sdf.stream_id,
            partition=message_context().partition,
        ).as_state(prefix=key, timestamp=timestamp)
        return func(value, key, timestamp, headers, state)

    return wrapper
