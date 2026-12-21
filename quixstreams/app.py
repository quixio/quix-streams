import contextlib
import copy
import functools
import logging
import signal
import time
import uuid
import warnings
from collections import defaultdict
from pathlib import Path
from threading import Event
from typing import Callable, List, Literal, Optional, Protocol, Tuple, Type, Union, cast

from confluent_kafka import TopicPartition
from pydantic import AliasGenerator, Field
from pydantic_settings import BaseSettings as PydanticBaseSettings
from pydantic_settings import PydanticBaseSettingsSource, SettingsConfigDict

from .context import copy_context, set_message_context
from .core.stream.functions.types import VoidExecutor
from .dataframe import DataFrameRegistry, StreamingDataFrame
from .error_callbacks import (
    ConsumerErrorCallback,
    ProcessingErrorCallback,
    ProducerErrorCallback,
    default_on_processing_error,
)
from .internal_consumer import InternalConsumer
from .internal_producer import InternalProducer
from .kafka import AutoOffsetReset, ConnectionConfig, Consumer, Producer
from .logging import LogLevel, configure_logging
from .models import (
    DeserializerType,
    SerializerType,
    TimestampExtractor,
    Topic,
    TopicAdmin,
    TopicConfig,
    TopicManager,
)
from .platforms.quix import (
    QuixKafkaConfigsBuilder,
    QuixTopicManager,
    check_state_dir,
    check_state_management_enabled,
    is_quix_deployment,
)
from .platforms.quix.env import QUIX_ENVIRONMENT
from .processing import ProcessingContext
from .runtracker import RunTracker
from .sinks import SinkManager
from .sources import BaseSource, SourceException, SourceManager
from .state import StateStoreManager
from .state.exceptions import StateRecoveryOffsetOutOfRange
from .state.recovery import RecoveryManager
from .state.rocksdb import OpenDeadline, RocksDBOpenAborted, RocksDBOptionsType
from .utils.settings import BaseSettings

__all__ = ("Application", "ApplicationConfig")

logger = logging.getLogger(__name__)
ProcessingGuarantee = Literal["at-least-once", "exactly-once"]
StateRecoveryOffsetReset = Literal["earliest", "latest", "match"]
MessageProcessedCallback = Callable[[str, int, int], None]

# Enforce idempotent producing for InternalProducer
_default_producer_extra_config = {"enable.idempotence": True}

# Default config for the internal consumer
_default_consumer_extra_config = {
    "fetch.queue.backoff.ms": 100,  # Make the consumer to fetch data more often
}

# Force assignment strategy to be "range" for co-partitioning in internal Consumers
consumer_extra_config_overrides = {"partition.assignment.strategy": "range"}

_default_max_poll_interval_ms = 300000
# The librdkafka default for "transaction.timeout.ms"
_default_transaction_timeout_ms = 60000

# Fraction of max.poll.interval.ms allotted to each bounded flush during a
# partition revoke. The revoke runs inside the rebalance callback (itself inside
# poll()), so each blocking step must finish well within the poll budget;
# overrunning re-triggers the livelock this PR fixes.
_REVOKE_FLUSH_FRACTION = 0.2

# Fraction of max.poll.interval.ms allotted to the *total* RocksDB open time
# across all partitions in a single _on_assign, shared via a per-assign deadline.
_REBALANCE_OPEN_BUDGET_FRACTION = 0.5


class TopicManagerFactory(Protocol):
    def __call__(
        self,
        topic_admin: TopicAdmin,
        consumer_group: str,
        timeout: float = 30,
        create_timeout: float = 60,
        auto_create_topics: bool = True,
        internal_topic_prefix: str = "",
    ) -> TopicManager: ...


class Application:
    """
    The main Application class.

    Typically, the primary object needed to get a kafka application up and running.

    Most functionality is explained the various methods, except for
    "column assignment".


    What it Does:

    - On init:
        - Provides defaults or helper methods for commonly needed objects
        - If `quix_sdk_token` is passed, configures the app to use the Quix Cloud.
    - When executed via `.run()` (after setup):
        - Initializes Topics and StreamingDataFrames
        - Facilitates processing of Kafka messages with a `StreamingDataFrame`
        - Handles all Kafka client consumer/producer responsibilities.


    Example Snippet:

    ```python
    from quixstreams import Application

    # Set up an `app = Application` and `sdf = StreamingDataFrame`;
    # add some operations to `sdf` and then run everything.

    app = Application(broker_address='localhost:9092', consumer_group='group')
    topic = app.topic('test-topic')
    df = app.dataframe(topic)
    df.apply(lambda value, context: print('New message', value))

    app.run()
    ```
    """

    def __init__(
        self,
        broker_address: Optional[Union[str, ConnectionConfig]] = None,
        *,
        quix_sdk_token: Optional[str] = None,
        quix_portal_api: Optional[str] = None,
        consumer_group: Optional[str] = None,
        auto_offset_reset: AutoOffsetReset = "latest",
        commit_interval: float = 5.0,
        commit_every: int = 0,
        consumer_extra_config: Optional[dict] = None,
        producer_extra_config: Optional[dict] = None,
        state_dir: Union[None, str, Path] = None,
        rocksdb_options: Optional[RocksDBOptionsType] = None,
        on_consumer_error: Optional[ConsumerErrorCallback] = None,
        on_processing_error: Optional[ProcessingErrorCallback] = None,
        on_producer_error: Optional[ProducerErrorCallback] = None,
        on_message_processed: Optional[MessageProcessedCallback] = None,
        consumer_poll_timeout: float = 1.0,
        producer_poll_timeout: float = 0.0,
        loglevel: Optional[Union[int, LogLevel]] = "INFO",
        auto_create_topics: bool = True,
        internal_topic_prefix: str = "",
        use_changelog_topics: bool = True,
        auto_recover_from_source_offset_out_of_range: bool = True,
        state_recovery_offset_reset: StateRecoveryOffsetReset = "earliest",
        quix_config_builder: Optional[QuixKafkaConfigsBuilder] = None,
        topic_manager: Optional[TopicManager] = None,
        request_timeout: float = 30,
        topic_create_timeout: float = 60,
        processing_guarantee: ProcessingGuarantee = "at-least-once",
        max_partition_buffer_size: int = 10000,
        broker_availability_timeout: float = 120.0,
    ):
        """
        :param broker_address: Connection settings for Kafka.
            Used by Producer, Consumer, and Admin clients.
            Accepts string with Kafka broker host and port formatted as `<host>:<port>`,
            or a ConnectionConfig object if authentication is required.
            Either this OR `quix_sdk_token` must be set to use `Application` (not both).
            Takes priority over quix auto-configuration.
            Linked Environment Variable: `Quix__Broker__Address`.
            Default: `None`
        :param quix_sdk_token: If using the Quix Cloud, the SDK token to connect with.
            Either this OR `broker_address` must be set to use Application (not both).
            Linked Environment Variable: `Quix__Sdk__Token`.
            Default: None (if not run on Quix Cloud)
              >***NOTE:*** the environment variable is set for you in the Quix Cloud
        :param quix_portal_api: If using the Quix Cloud, the cluster API URL to use.
            Use it to connect to the dedicated Quix Cloud environment.
            Linked Environment Variable: `Quix__Portal__Api`.
              >***NOTE:*** the environment variable is set for you in the Quix Cloud
        :param consumer_group: Kafka consumer group.
            Passed as `group.id` to `confluent_kafka.Consumer`.
            Linked Environment Variable: `Quix__Consumer_Group`.
            Default - "quixstreams-default" (set during init)
              >***NOTE:*** Quix Applications will prefix it with the Quix workspace id.
        :param commit_interval: How often to commit the processed messages in seconds.
            Default - 5.0.
        :param commit_every: Commit the checkpoint after processing N messages.
            Use this parameter for more granular control of the commit schedule.
            If the value is > 0, the application will commit the checkpoint after
            processing the specified number of messages across all the assigned
            partitions.
            If the value is <= 0, only the `commit_interval` will be considered.
            Default - 0.
                >***NOTE:*** Only input offsets are counted, and the application
                > may produce more results than the number of incoming messages.
        :param auto_offset_reset: Consumer `auto.offset.reset` setting
        :param consumer_extra_config: A dictionary with additional options that
            will be passed to `confluent_kafka.Consumer` as is.
        :param producer_extra_config: A dictionary with additional options that
            will be passed to `confluent_kafka.Producer` as is.
        :param state_dir: path to the application state directory.
            Linked Environment Variable: `Quix__State__Dir`.
            Default - `"state"`.
        :param rocksdb_options: RocksDB options.
            If `None`, the default options will be used.
        :param consumer_poll_timeout: timeout for `InternalConsumer.poll()`. Default - `1.0`s
        :param producer_poll_timeout: timeout for `InternalProducer.poll()`. Default - `0`s.
        :param on_message_processed: a callback triggered when message is successfully
            processed.
        :param loglevel: a log level for "quixstreams" logger.
            Should be a string or None.
            If `None` is passed, no logging will be configured.
            You may pass `None` and configure "quixstreams" logger
            externally using `logging` library.
            Default - `"INFO"`.
        :param auto_create_topics: Create all `Topic`s made via Application.topic()
            Default - `True`
        :param internal_topic_prefix: Prefix for generated changelog and repartition
            topic names, including any separator (e.g. `"dev-"`). Default - `""`.
            If you supply a custom `topic_manager`, set the prefix on that manager.
        :param use_changelog_topics: Use changelog topics to back stateful operations
            Default - `True`
        :param auto_recover_from_source_offset_out_of_range: If `True`, stateful
            applications will delete local state for an assigned partition when the
            committed source offset is older than the broker's retained offsets. The
            source offset used after recovery is controlled by
            `state_recovery_offset_reset`. If `False`, the application raises
            `StateRecoveryOffsetOutOfRange` instead. Default - `True`.
        :param state_recovery_offset_reset: Source offset reset policy to use after
            automatic state recovery deletes local state because the committed source
            offset is no longer retained by Kafka. Use `"earliest"` to use the broker
            low watermark as the changelog recovery boundary and resume source
            consumption from there. Use `"latest"` to resume source consumption from
            the broker high watermark and skip changelog records that carry processed
            source-offset metadata; older changelog records without this metadata may
            still be applied. Use `"match"` to follow `auto_offset_reset` (`"error"`
            raises `StateRecoveryOffsetOutOfRange`). Default - `"earliest"`.
        :param topic_manager: A `TopicManager` instance
        :param request_timeout: timeout (seconds) for REST-based requests
        :param topic_create_timeout: timeout (seconds) for topic create finalization
        :param processing_guarantee: Use "exactly-once" or "at-least-once" processing.
        :param max_partition_buffer_size:  the maximum number of messages to buffer per topic partition to consider it full.
            The buffering is used to consume messages in-order between multiple partitions with the same number.
            It is a soft limit, and the actual number of buffered messages can be up to x2 higher.
            Lower value decreases the memory use, but increases the latency.
            Default - `10000`.
        :param broker_availability_timeout: timeout in seconds. If all Kafka brokers
            are unavailable for longer than this, the Application will raise a
            ``KafkaBrokerUnavailableError`` to allow the orchestrator to restart
            the application with fresh connections.
            Set to ``0`` to disable the check.
            Default - ``120.0``s (2 minutes).

        <br><br>***Error Handlers***<br>
        To handle errors, `Application` accepts callbacks triggered when
            exceptions occur on different stages of stream processing. If the callback
            returns `True`, the exception will be ignored. Otherwise, the exception
            will be propagated and the processing will eventually stop.
        :param on_consumer_error: triggered when internal `InternalConsumer` fails
            to poll Kafka or cannot deserialize a message.
        :param on_processing_error: triggered when exception is raised within
            `StreamingDataFrame.process()`.
        :param on_producer_error: triggered when `InternalProducer` fails to serialize
            or to produce a message to Kafka, or when Kafka reports a delivery error
            for a message produced from a `StreamingDataFrame` (the callback
            receives the `Row` of the failed message).
            Delivery errors for changelog and repartition topics are never
            passed to the callback. While a `Row` is being processed they are
            still raised through `on_processing_error`, which may suppress
            them.
        <br><br>***Quix Cloud Parameters***<br>
        :param quix_config_builder: instance of `QuixKafkaConfigsBuilder` to be used
            instead of the default one.
            > NOTE: It is recommended to just use `quix_sdk_token` instead.
        """
        configure_logging(loglevel=loglevel)

        producer_extra_config = producer_extra_config or {}
        consumer_extra_config = consumer_extra_config or {}

        if state_dir is None:
            state_dir = QUIX_ENVIRONMENT.state_dir or (
                "/app/state" if is_quix_deployment() else "state"
            )
        state_dir = Path(state_dir)

        broker_address = broker_address or QUIX_ENVIRONMENT.broker_address
        consumer_group = (
            consumer_group or QUIX_ENVIRONMENT.consumer_group or "quixstreams-default"
        )

        if broker_address:
            # If broker_address is passed to the app it takes priority over any quix configuration
            self._is_quix_app = False
            self._topic_manager_factory: TopicManagerFactory = TopicManager
            if isinstance(broker_address, str):
                broker_address = ConnectionConfig(bootstrap_servers=broker_address)
            consumer_group_prefix = ""
        else:
            self._is_quix_app = True
            quix_sdk_token = quix_sdk_token or QUIX_ENVIRONMENT.sdk_token

            if quix_config_builder:
                quix_app_source = "Quix Config Builder"
                if quix_sdk_token:
                    warnings.warn(
                        "'quix_config_builder' is not necessary when an SDK token is defined; "
                        "we recommend letting the Application generate it automatically"
                    )
            elif quix_sdk_token:
                quix_app_source = "Quix SDK Token"
                quix_portal_api = quix_portal_api or QUIX_ENVIRONMENT.portal_api
                if not quix_portal_api:
                    raise ValueError(
                        'Either "quix_portal_api" must be provided or '
                        '"Quix__Portal__Api" environment variable must be set'
                    )
                quix_config_builder = QuixKafkaConfigsBuilder.from_credentials(
                    quix_sdk_token=quix_sdk_token,
                    quix_portal_api=cast(str, quix_portal_api),  # cast to please mypy
                )
            else:
                raise ValueError(
                    'Either "broker_address" or "quix_sdk_token" must be provided'
                )

            # SDK Token or QuixKafkaConfigsBuilder were provided
            logger.info(
                f"{quix_app_source} detected; "
                f"the application will connect to Quix Cloud brokers "
                f'(quix_portal_api="{quix_portal_api}")'
            )
            self._topic_manager_factory = functools.partial(
                QuixTopicManager, quix_config_builder=quix_config_builder
            )
            # Check if the state dir points to the mounted PVC while running on Quix
            check_state_dir(state_dir=state_dir)
            quix_app_config = quix_config_builder.get_application_config(consumer_group)

            broker_address = quix_app_config.librdkafka_connection_config
            consumer_group = quix_app_config.consumer_group
            consumer_extra_config.update(quix_app_config.librdkafka_extra_config)
            producer_extra_config.update(quix_app_config.librdkafka_extra_config)
            consumer_group_prefix = quix_config_builder.workspace_id

        if processing_guarantee == "exactly-once":
            producer_extra_config["transactional.id"] = resolve_transactional_id(
                producer_extra_config.get("transactional.id"), consumer_group_prefix
            )

        self._config = ApplicationConfig(
            broker_address=broker_address,
            consumer_group=consumer_group,
            consumer_group_prefix=consumer_group_prefix,
            auto_offset_reset=auto_offset_reset,
            commit_interval=commit_interval,
            commit_every=commit_every,
            # Add default values to the producer config, but allow them to be overwritten
            # by the provided producer_extra_config dict
            producer_extra_config={
                **_default_producer_extra_config,
                **producer_extra_config,
            },
            consumer_extra_config={
                **_default_consumer_extra_config,
                **consumer_extra_config,
            },
            processing_guarantee=processing_guarantee,
            consumer_poll_timeout=consumer_poll_timeout,
            producer_poll_timeout=producer_poll_timeout,
            auto_create_topics=auto_create_topics,
            internal_topic_prefix=internal_topic_prefix,
            request_timeout=request_timeout,
            topic_create_timeout=topic_create_timeout,
            state_dir=state_dir,
            rocksdb_options=rocksdb_options,
            use_changelog_topics=use_changelog_topics,
            auto_recover_from_source_offset_out_of_range=auto_recover_from_source_offset_out_of_range,
            state_recovery_offset_reset=state_recovery_offset_reset,
            max_partition_buffer_size=max_partition_buffer_size,
        )

        self._on_message_processed = on_message_processed
        self._on_processing_error = on_processing_error or default_on_processing_error
        if broker_availability_timeout < 0:
            raise ValueError(
                f"broker_availability_timeout must be >= 0, "
                f"got {broker_availability_timeout}"
            )
        self._broker_availability_timeout = broker_availability_timeout

        self._consumer = self._get_internal_consumer(
            on_error=on_consumer_error,
            extra_config_overrides=consumer_extra_config_overrides,
        )
        self._producer = self._get_internal_producer(on_error=on_producer_error)
        self._running = False
        self._failed = False
        # Signals to state store partitions that the application is stopping, so
        # a partition stuck in its open-retry loop (e.g. waiting on a RocksDB
        # lock held by another instance) aborts promptly instead of sleeping
        # through the whole retry budget.
        self._stop_event = Event()
        # Shared per-assign RocksDB-open budget. Armed at the start of
        # _on_assign and disarmed in its finally, it bounds the *total* serial
        # open time across all partitions in one rebalance so multiple contended
        # partitions cannot push _on_assign past max.poll.interval.ms.
        self._open_deadline = OpenDeadline()

        self._topic_manager = topic_manager or self._get_topic_manager()

        producer = None
        migration_producer = None
        recovery_manager = None
        if self._config.use_changelog_topics:
            producer = self._producer
            recovery_manager = RecoveryManager(
                consumer=self._consumer,
                topic_manager=self._topic_manager,
                broker_availability_timeout=self._broker_availability_timeout,
            )
            if self._config.exactly_once:
                # Under exactly-once the main
                # changelog producer is transactional, so flush() does not make
                # records durable until the checkpoint transaction commits. The
                # legacy-TTL migration/backfill paths write local state right after
                # producing each chunk (changelog-first), so they need a producer
                # whose flush()==durable. Create a dedicated NON-transactional
                # producer used ONLY for those migration records; normal changelog
                # production stays on the transactional producer. The underlying
                # librdkafka producer is created lazily on first use, so this is a
                # no-op object for the common no-migration case.
                migration_producer = self._get_internal_producer(transactional=False)

        self._state_manager = StateStoreManager(
            group_id=self._config.consumer_group,
            state_dir=self._config.state_dir,
            rocksdb_options=self._config.rocksdb_options,
            producer=producer,
            recovery_manager=recovery_manager,
            migration_producer=migration_producer,
            stop_event=self._stop_event,
            open_deadline=self._open_deadline,
        )

        self._source_manager = SourceManager()
        self._sink_manager = SinkManager()
        self._dataframe_registry = DataFrameRegistry()
        self._processing_context = ProcessingContext(
            commit_interval=self._config.commit_interval,
            commit_every=self._config.commit_every,
            producer=self._producer,
            consumer=self._consumer,
            state_manager=self._state_manager,
            exactly_once=self._config.exactly_once,
            sink_manager=self._sink_manager,
            dataframe_registry=self._dataframe_registry,
            revoke_flush_timeout=self._config.revoke_flush_timeout,
            max_poll_interval=self._config.flush_timeout,
            transaction_timeout=self._config.transaction_timeout,
        )
        self._run_tracker = RunTracker()

    @property
    def config(self) -> "ApplicationConfig":
        return self._config

    @property
    def is_quix_app(self) -> bool:
        return self._is_quix_app

    @classmethod
    def Quix(cls, *args, **kwargs):
        """
        RAISES EXCEPTION: DEPRECATED.

        use Application() with "quix_sdk_token" parameter or set the "Quix__Sdk__Token"
        environment variable.
        """

        raise AttributeError(
            "Application.Quix() is now deprecated; "
            "To connect to Quix Cloud, "
            'use Application() with "quix_sdk_token" parameter or set the '
            '"Quix__Sdk__Token" environment variable'
        )

    def _get_topic_manager(self) -> TopicManager:
        """
        Create a TopicAdmin using the application config

        Used to create the application topic admin as well as the sources topic admins
        """
        return self._topic_manager_factory(
            topic_admin=TopicAdmin(
                broker_address=self._config.broker_address,
                extra_config=self._config.producer_extra_config,
            ),
            consumer_group=self._config.consumer_group,
            timeout=self._config.request_timeout,
            create_timeout=self._config.topic_create_timeout,
            auto_create_topics=self._config.auto_create_topics,
            internal_topic_prefix=self._config.internal_topic_prefix,
        )

    def topic(
        self,
        name: str,
        value_deserializer: DeserializerType = "json",
        key_deserializer: DeserializerType = "bytes",
        value_serializer: SerializerType = "json",
        key_serializer: SerializerType = "bytes",
        config: Optional[TopicConfig] = None,
        timestamp_extractor: Optional[TimestampExtractor] = None,
    ) -> Topic:
        """
        Create a topic definition.

        Allows you to specify serialization that should be used when consuming/producing
        to the topic in the form of a string name (i.e. "json" for JSON) or a
        serialization class instance directly, like JSONSerializer().


        Example Snippet:

        ```python
        from quixstreams import Application

        # Specify an input and output topic for a `StreamingDataFrame` instance,
        # where the output topic requires adjusting the key serializer.

        app = Application()
        input_topic = app.topic("input-topic", value_deserializer="json")
        output_topic = app.topic(
            "output-topic", key_serializer="str", value_serializer=JSONSerializer()
        )
        sdf = app.dataframe(input_topic)
        sdf.to_topic(output_topic)
        ```

        :param name: topic name
            >***NOTE:*** If the application is created via `Quix.Application()`,
              the topic name will be prefixed by Quix workspace id, and it will
              be `<workspace_id>-<name>`
        :param value_deserializer: a deserializer type for values; default="json"
        :param key_deserializer: a deserializer type for keys; default="bytes"
        :param value_serializer: a serializer type for values; default="json"
        :param key_serializer: a serializer type for keys; default="bytes"
        :param config: optional topic configurations (for creation/validation)
            >***NOTE:*** will not create without Application's auto_create_topics set
            to True (is True by default)

        :param timestamp_extractor: a callable that returns a timestamp in
            milliseconds from a deserialized message. Default - `None`.

        Example Snippet:

        ```python
        app = Application(...)


        def custom_ts_extractor(
            value: Any,
            headers: Optional[List[Tuple[str, bytes]]],
            timestamp: float,
            timestamp_type: TimestampType,
        ) -> int:
            return value["timestamp"]

        topic = app.topic("input-topic", timestamp_extractor=custom_ts_extractor)
        ```


        :return: `Topic` object
        """
        return self._topic_manager.topic(
            name=name,
            key_serializer=key_serializer,
            value_serializer=value_serializer,
            key_deserializer=key_deserializer,
            value_deserializer=value_deserializer,
            create_config=config,
            timestamp_extractor=timestamp_extractor,
        )

    def dataframe(
        self,
        topic: Optional[Topic] = None,
        source: Optional[BaseSource] = None,
    ) -> StreamingDataFrame:
        """
        A simple helper method that generates a `StreamingDataFrame`, which is used
        to define your message processing pipeline.

        The topic is what the `StreamingDataFrame` will use as its input, unless
        a source is provided (`topic` is optional when using a `source`).

        If both `topic` AND `source` are provided, the source will write to that topic
        instead of its default topic (which the `StreamingDataFrame` then consumes).

        See :class:`quixstreams.dataframe.StreamingDataFrame` for more details.

        Example Snippet:

        ```python
        from quixstreams import Application

        # Set up an `app = Application` and  `sdf = StreamingDataFrame`;
        # add some operations to `sdf` and then run everything.

        app = Application(broker_address='localhost:9092', consumer_group='group')
        topic = app.topic('test-topic')
        df = app.dataframe(topic)
        df.apply(lambda value, context: print('New message', value)

        app.run()
        ```


        :param topic: a `quixstreams.models.Topic` instance
            to be used as an input topic.
        :param source: a `quixstreams.sources` "BaseSource" instance
        :return: `StreamingDataFrame` object
        """

        if source is not None:
            topic = self.add_source(source, topic)

        if topic is None:
            raise ValueError("one of `source` or `topic` is required")

        sdf = StreamingDataFrame(
            topic,
            topic_manager=self._topic_manager,
            processing_context=self._processing_context,
            registry=self._dataframe_registry,
        )
        self._dataframe_registry.register_root(sdf)

        return sdf

    def stop(self, fail: bool = False):
        """
        Stop the internal poll loop and the message processing.

        Only necessary when manually managing the lifecycle of the `Application` (
        likely through some sort of threading).

        To otherwise stop an application, either send a `SIGTERM` to the process
        (like Kubernetes does) or perform a typical `KeyboardInterrupt` (`Ctrl+C`).

        :param fail: if True, signals that application is stopped due
            to unhandled exception, and it shouldn't commit the current checkpoint.
        """

        self._run_tracker.stop()
        # Unblock any state partition waiting on its open-retry backoff
        self._stop_event.set()
        if fail:
            # Update "_failed" only when fail=True to prevent stop(failed=False) from
            # resetting it
            self._failed = True

        if self._state_manager.using_changelogs:
            self._state_manager.stop_recovery()

    def _get_internal_producer(
        self,
        on_error: Optional[ProducerErrorCallback] = None,
        transactional: Optional[bool] = None,
    ) -> InternalProducer:
        """
        Create InternalProducer using the application config

        Used to create the application producer as well as the sources producers
        """

        if transactional is None:
            transactional = self._config.exactly_once

        extra_config = self._config.producer_extra_config
        if not transactional:
            # A non-transactional InternalProducer (the legacy-TTL migration
            # producer created under exactly-once at __init__, or a Sources
            # producer) must NOT inherit the shared ``transactional.id`` injected
            # into ``producer_extra_config`` under exactly-once (see __init__): a
            # non-transactional producer carrying a transactional.id corrupts it
            # for itself and for any transactional producer created afterwards.
            # Strip it on a SHALLOW copy: the only mutation is this top-level
            # ``pop``, so copying the dict is enough to leave the shared config
            # untouched. Deep-copying would also copy every VALUE, which breaks
            # any legitimately non-picklable entry (an ``ssl.SSLContext``, a lock,
            # a client handle) with ``TypeError: cannot pickle ...`` -- and this
            # runs from ``__init__`` for every non-transactional app producer.
            # The transactional path keeps the config verbatim (id resolves as
            # before).
            extra_config = dict(extra_config)
            extra_config.pop("transactional.id", None)

        return InternalProducer(
            broker_address=self._config.broker_address,
            extra_config=extra_config,
            flush_timeout=self._config.flush_timeout,
            on_error=on_error,
            transactional=transactional,
        )

    def get_producer(self, transactional: bool = False) -> Producer:
        """
        Create and return a pre-configured Producer instance.
        The Producer is initialized with params passed to Application.

        It's useful for producing data to Kafka outside the standard Application processing flow,
        (e.g. to produce test data into a topic).
        Using this within the StreamingDataFrame functions is not recommended, as it creates a new Producer
        instance each time, which is not optimized for repeated use in a streaming pipeline.

        :param transactional: if True, the producer will be configured to use transactions
            regardless of Application's processing guarantee setting. But the responsibility
            for beginning and committing the transaction is on the user.
            Default - False.

        Example Snippet:

        ```python
        from quixstreams import Application

        app = Application(...)
        topic = app.topic("input")

        with app.get_producer() as producer:
            for i in range(100):
                producer.produce(topic=topic.name, key=b"key", value=b"value")
        ```
        """
        extra_config = copy.deepcopy(self._config.producer_extra_config)
        if transactional:
            extra_config["transactional.id"] = resolve_transactional_id(
                extra_config.get("transactional.id"), self._config.consumer_group_prefix
            )
        else:
            extra_config.pop("transactional.id", None)

        return Producer(
            broker_address=self._config.broker_address,
            extra_config=extra_config,
            transactional=transactional,
        )

    def _get_internal_consumer(
        self,
        on_error: Optional[ConsumerErrorCallback] = None,
        extra_config_overrides: Optional[dict] = None,
    ) -> InternalConsumer:
        """
        Create an InternalConsumer using the application config

        Used to create the application consumer as well as the sources consumers
        """
        extra_config_overrides = extra_config_overrides or {}
        # Override the existing "extra_config" with new values
        extra_config = {
            **self._config.consumer_extra_config,
            **extra_config_overrides,
        }
        return InternalConsumer(
            broker_address=self._config.broker_address,
            consumer_group=self._config.consumer_group,
            auto_offset_reset=self._config.auto_offset_reset,
            auto_commit_enable=False,  # Disable auto commit and manage commits manually
            max_partition_buffer_size=self._config.max_partition_buffer_size,
            extra_config=extra_config,
            on_error=on_error,
        )

    def get_consumer(self, auto_commit_enable: bool = True) -> Consumer:
        """
        Create and return a pre-configured Consumer instance.
        The Consumer is initialized with params passed to Application.

        It's useful for consuming data from Kafka outside the standard
        Application processing flow.
        (e.g., to consume test data from a topic).
        Using it within the StreamingDataFrame functions is not recommended, as it
        creates a new Consumer instance
        each time, which is not optimized for repeated use in a streaming pipeline.

        Note: By default, this consumer does not autocommit the consumed offsets to allow
        at-least-once processing.
        To store the offset call store_offsets() after processing a message.
        If autocommit is necessary set `enable.auto.offset.store` to True in
        the consumer config when creating the app.

        Example Snippet:

        ```python
        from quixstreams import Application

        app = Application(...)
        topic = app.topic("input")

        with app.get_consumer() as consumer:
            consumer.subscribe([topic.name])
            while True:
                msg = consumer.poll(timeout=1.0)
                if msg is not None:
                    # Process message
                    # Optionally commit the offset
                    # consumer.store_offsets(msg)

        ```

        :param auto_commit_enable: Enable or disable auto commit
            Default - True
        """

        return Consumer(
            broker_address=self._config.broker_address,
            consumer_group=self._config.consumer_group,
            auto_offset_reset=self._config.auto_offset_reset,
            auto_commit_enable=auto_commit_enable,
            extra_config=self._config.consumer_extra_config,
        )

    def clear_state(self):
        """
        Clear the state of the application.
        """
        self._state_manager.clear_stores()

    def add_source(self, source: BaseSource, topic: Optional[Topic] = None) -> Topic:
        """
        Add a source to the application.

        Use when no transformations (which requires a `StreamingDataFrame`) are needed.

        See :class:`quixstreams.sources.base.BaseSource` for more details.

        :param source: a :class:`quixstreams.sources.BaseSource` instance
        :param topic: the :class:`quixstreams.models.Topic` instance the source will produce to
            Default - the topic generated by the `source.default_topic()` method.
            Note: the names of default topics are prefixed with "source__".
        """
        if not topic:
            # Prefix the name of the default topic generated by the Source
            # for visibility across all the topics.
            default_topic = source.default_topic()
            default_topic = default_topic.__clone__(
                name=f"source__{default_topic.name}"
            )
            topic = self._topic_manager.register(default_topic)

        self._source_manager.register(
            source,
            topic,
            self._get_internal_producer(transactional=False),
            self._get_internal_consumer(
                extra_config_overrides=consumer_extra_config_overrides
            ),
            self._get_topic_manager(),
            broker_availability_timeout=self._broker_availability_timeout,
        )
        return topic

    def run(
        self,
        dataframe: Optional[StreamingDataFrame] = None,
        timeout: float = 0.0,
        count: int = 0,
        collect: bool = True,
        metadata: bool = False,
    ) -> list[dict]:
        """
        Start processing data from Kafka using provided `StreamingDataFrame`

        Once started, it can be safely terminated with a `SIGTERM` signal
        (like Kubernetes does) or a typical `KeyboardInterrupt` (`Ctrl+C`).

        Alternatively, stop conditions can be set (typically for debugging purposes);
            has the option of stopping after a number of outputs, timeout, or both.

        Not setting a timeout or count limit will result in the Application running
          indefinitely (expected production behavior).


        Stop Condition Details:

        A `timeout` will immediately stop an Application once no new messages have
        been consumed after T seconds (after rebalance and recovery).

        A `count` will make the application to wait until N total outputs
        are processed from all the input topics after an initial rebalance
        and recovery.
        Note that each message may produce from 0 to N outputs depending
        on the processing code.

        If `timeout` is not set, the Application runs until the `count` is hit.

        If `timeout` and `count` are used together (which is the recommended pattern for
        debugging), either condition will trigger a stop.


        Example Snippet:

        ```python
        from quixstreams import Application

        # Set up an `app = Application` and  `sdf = StreamingDataFrame`;
        # add some operations to `sdf` and then run everything.

        app = Application(broker_address='localhost:9092', consumer_group='group')
        topic = app.topic('test-topic')
        df = app.dataframe(topic)
        df.apply(lambda value, context: print('New message', value)

        app.run()  # could pass `timeout=5` here, for example
        ```
        :param dataframe: DEPRECATED - do not use; sdfs are now automatically tracked.

        :param timeout: maximum time to wait for a new message.
            Default: 0.0 (infinite)
        :param count: stop the application after processing N outputs.
            Default: 0 (infinite)
        :param collect: if True, collect the outputs and return them as a list of dictionaries
            in the format defined by the `metadata` parameter.
            This parameter is effective only when `timeout` or `count` are passed.
            Default: `True`.
        :param metadata: if True, the collected outputs will contain values, keys,
            timestamps, offsets, topics and partitions.
            Otherwise, only values are collected.
            This parameter is effective only if `collect=True` and `timeout` or `count` are passed.
            Default - `False`.
        """
        if dataframe is not None:
            warnings.warn(
                "Application.run() received a `dataframe` argument which is "
                "no longer used (StreamingDataFrames are now tracked automatically); "
                "the argument should be removed.",
                FutureWarning,
            )
        if not self._dataframe_registry.consumer_topics:
            # This is a plain source (no SDF), so a timeout is the only valid stopper.
            if count:
                raise ValueError(
                    "Can only provide a timeout to .run() when running "
                    "a plain Source (no StreamingDataFrame)."
                )
        self._run_tracker.reset()
        self._stop_event.clear()
        self._run_tracker.set_stop_condition(timeout=timeout, count=count)
        self._setup_signal_handlers()

        logger.info(
            f"Starting the Application with the config: "
            f'broker_address="{self._config.broker_address}" '
            f'consumer_group="{self._config.consumer_group}" '
            f'auto_offset_reset="{self._config.auto_offset_reset}" '
            f"commit_interval={self._config.commit_interval}s "
            f"commit_every={self._config.commit_every} "
            f'processing_guarantee="{self._config.processing_guarantee}"'
        )
        if self.is_quix_app:
            self._quix_runtime_init()

        exit_stack = contextlib.ExitStack()
        exit_stack.enter_context(self._processing_context)
        exit_stack.enter_context(self._state_manager)
        exit_stack.enter_context(self._consumer)
        exit_stack.enter_context(self._source_manager)
        exit_stack.push(self._exception_handler)

        with exit_stack:
            # Subscribe to topics in Kafka and start polling
            if self._dataframe_registry.consumer_topics:
                collector = self._run_tracker.get_collector(
                    collect=collect, metadata=metadata
                )
                self._run_dataframe(sink=collector)
            else:
                self._run_sources()

        return self._run_tracker.collected

    def _exception_handler(self, exc_type, exc_val, exc_tb):
        # A RocksDBOpenAborted means the open-retry loop was intentionally
        # interrupted by a graceful stop (SIGTERM / stop()). Exit clean and keep
        # _failed False so the consumer close still commits healthy partitions
        # in _on_revoke.
        if exc_type is not None and issubclass(exc_type, RocksDBOpenAborted):
            self.stop(fail=False)
            return True  # suppress: graceful stop, not a failure

        # Sources and the application are independent.
        # If a source fails, the application can shutdown gracefully.
        fail = exc_val is not None and exc_type is not SourceException
        self.stop(fail=fail)
        return False

    def _run_dataframe(self, sink: Optional[VoidExecutor] = None):
        changelog_topics = self._topic_manager.changelog_topics_list

        # set refs for performance improvements
        state_manager = self._state_manager
        processing_context = self._processing_context
        source_manager = self._source_manager
        process_message = self._process_message
        run_periodic_tasks = self._dataframe_registry.run_periodic_tasks
        printer = self._processing_context.printer
        run_tracker = self._run_tracker
        consumer = self._consumer

        consumer.subscribe(
            topics=self._dataframe_registry.consumer_topics + changelog_topics,
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
            on_lost=self._on_lost,
        )

        dataframes_composed = self._dataframe_registry.compose_all(sink=sink)

        processing_context.init_checkpoint()
        run_tracker.set_as_running()
        logger.info("The application started and is now processing incoming messages")
        # Start polling Kafka for messages and callbacks
        while run_tracker.running:
            if state_manager.recovery_required:
                state_manager.do_recovery()
                run_tracker.timeout_refresh()
            else:
                process_message(dataframes_composed)
                run_periodic_tasks()
                processing_context.commit_checkpoint()
                consumer.resume_backpressured()
                source_manager.raise_for_error()
                if self._broker_availability_timeout:
                    self._producer.raise_if_broker_unavailable(
                        self._broker_availability_timeout
                    )
                    self._consumer.raise_if_broker_unavailable(
                        self._broker_availability_timeout
                    )
                printer.print()
                run_tracker.update_status()

        logger.info("Stopping the application")
        processing_context.commit_checkpoint(force=True)

    def _run_sources(self):
        run_tracker = self._run_tracker
        source_manager = self._source_manager

        run_tracker.set_as_running()
        source_manager.start_sources()
        while run_tracker.running and source_manager.is_alive():
            source_manager.raise_for_error()
            if self._broker_availability_timeout:
                self._producer.raise_if_broker_unavailable(
                    self._broker_availability_timeout
                )
                self._consumer.raise_if_broker_unavailable(
                    self._broker_availability_timeout
                )
            run_tracker.update_status()
            time.sleep(1)
        self.stop()

    def _quix_runtime_init(self):
        """
        Do a runtime setup only applicable to a Quix Application instance
        - Ensure that "State management" flag is enabled for deployment if the app
          is stateful and is running in Quix Cloud
        """
        # Ensure that state management is enabled if application is stateful
        if self._state_manager.stores:
            check_state_management_enabled()

    def _process_message(self, dataframe_composed):
        # Serve producer callbacks
        self._producer.poll(self._config.producer_poll_timeout)
        rows = self._consumer.poll_row(
            timeout=self._config.consumer_poll_timeout,
            buffered=self._dataframe_registry.requires_time_alignment,
        )

        if rows is None:
            self._run_tracker.set_message_consumed(False)
            return

        # Deserializer may return multiple rows for a single message
        rows = rows if isinstance(rows, list) else [rows]
        if not rows:
            return

        first_row = rows[0]
        topic_name, partition, offset = (
            first_row.topic,
            first_row.partition,
            first_row.offset,
        )

        for row in rows:
            context = copy_context()
            context.run(set_message_context, row.context)
            try:
                # Execute StreamingDataFrame in a context
                context.run(
                    dataframe_composed[topic_name],
                    row.value,
                    row.key,
                    row.timestamp,
                    row.headers,
                )
            except Exception as exc:
                # TODO: This callback might be triggered because of Producer
                #  errors too because they happen within ".process()"
                to_suppress = self._on_processing_error(exc, row, logger)
                if not to_suppress:
                    raise

        # Store the message offset after it's successfully processed
        self._processing_context.store_offset(
            topic=topic_name, partition=partition, offset=offset
        )
        self._run_tracker.set_message_consumed(True)
        self._producer._broker_available()  # noqa: SLF001
        self._consumer._broker_available()  # noqa: SLF001

        if self._on_message_processed is not None:
            self._on_message_processed(topic_name, partition, offset)

    def _resolve_source_offset_recovery_targets(
        self,
        topic: str,
        partition: int,
        lowwater: int,
        highwater: int,
    ) -> tuple[Literal["earliest", "latest"], int, int]:
        offset_reset = self._config.state_recovery_offset_reset
        if offset_reset == "match":
            if self._config.auto_offset_reset == "error":
                message = (
                    f'Cannot automatically recover state for "{topic}[{partition}]" '
                    'with `state_recovery_offset_reset="match"` because '
                    '`auto_offset_reset` is "error". Set '
                    '`state_recovery_offset_reset` to "earliest" or "latest", or set '
                    "`auto_recover_from_source_offset_out_of_range=False` to fail "
                    "without deleting local state."
                )
                logger.error(message)
                raise StateRecoveryOffsetOutOfRange(message)
            offset_reset = self._config.auto_offset_reset

        if offset_reset == "earliest":
            return "earliest", lowwater, lowwater

        # Use a recovery boundary of zero so existing changelog records with processed
        # source offsets are skipped after the local state has been intentionally reset.
        return "latest", highwater, 0

    def _on_assign(self, _, topic_partitions: List[TopicPartition]):
        """
        Assign new topic partitions to consumer and state.

        :param topic_partitions: list of `TopicPartition` from Kafka
        """
        # sometimes "empty" calls happen, probably updating the consumer epoch
        if not topic_partitions:
            return
        logger.debug("Rebalancing: assigning partitions")

        # Arm the shared per-assign RocksDB-open budget for the whole callback so
        # the total open time across all assigned partitions is bounded. Disarmed
        # in the finally so opens outside a rebalance (e.g. sources) stay
        # unbounded.
        self._open_deadline.arm(
            self._config.flush_timeout * _REBALANCE_OPEN_BUDGET_FRACTION
        )
        try:
            self._assign_partitions(topic_partitions)
        finally:
            self._open_deadline.disarm()

    def _assign_partitions(self, topic_partitions: List[TopicPartition]):
        """
        Assign store partitions for the given topic partitions under the armed
        per-assign open budget. Split out of `_on_assign` so the arm/disarm of
        the shared open deadline stays readable.

        :param topic_partitions: list of `TopicPartition` from Kafka
        """
        # Only start the sources once the consumer is assigned. Otherwise a source
        # can produce data before the consumer starts. If that happens on a new
        # consumer with `auto_offset_reset` set to `latest` the consumer will not
        # get the source data.
        self._source_manager.start_sources()

        # Assign partitions manually to pause the changelog topics
        self._consumer.assign(topic_partitions)
        # Pause changelog topic+partitions immediately after assignment
        non_changelog_topics = self._topic_manager.non_changelog_topics
        changelog_tps = [
            tp for tp in topic_partitions if tp.topic not in non_changelog_topics
        ]
        self._consumer.pause(changelog_tps)
        # The `assign()` above also resets the paused state of the data partitions.
        # When this callback fires from the `poll()` inside a running recovery loop,
        # those partitions must go back to paused before anything else runs, or the
        # recovery loop starts fetching source messages it cannot process. Covers
        # partitions that never reach `RecoveryManager.assign_partition` because
        # they have no stateful store. No-op outside an active recovery.
        self._state_manager.pause_assigned_data_partitions(topic_partitions)

        if self._state_manager.stores:
            non_changelog_tps = [
                tp for tp in topic_partitions if tp.topic in non_changelog_topics
            ]
            assigned_source_tps = {
                (tp.topic, tp.partition): tp for tp in non_changelog_tps
            }
            committed_tps = self._consumer.committed(
                partitions=non_changelog_tps, timeout=30
            )
            committed_offsets: dict[int, dict[str, int]] = defaultdict(dict)
            for tp in committed_tps:
                if tp.error:
                    raise RuntimeError(
                        f"Failed to get committed offsets for "
                        f'"{tp.topic}[{tp.partition}]" from the broker: {tp.error}'
                    )
                lowwater, highwater = self._consumer.get_watermark_offsets(
                    TopicPartition(topic=tp.topic, partition=tp.partition),
                    timeout=30,
                )
                if 0 <= tp.offset < lowwater:
                    if not self._config.auto_recover_from_source_offset_out_of_range:
                        message = (
                            f"Consumer group offset {tp.offset} for topic "
                            f"{tp.topic}[{tp.partition}] is below the broker low "
                            f"watermark {lowwater}. State cannot be recovered safely "
                            f"from retained source data. Broker high watermark is "
                            f"{highwater}; auto_offset_reset is "
                            f'"{self._config.auto_offset_reset}". Reset the consumer '
                            "group offset and clear/rebuild local state, or start "
                            "with a new consumer group/state directory."
                        )
                        logger.error(message)
                        raise StateRecoveryOffsetOutOfRange(message)

                    (
                        source_offset_reset,
                        source_offset_target,
                        recovery_offset_target,
                    ) = self._resolve_source_offset_recovery_targets(
                        topic=tp.topic,
                        partition=tp.partition,
                        lowwater=lowwater,
                        highwater=highwater,
                    )

                    for stream_id in self._dataframe_registry.get_stream_ids(
                        topic_name=tp.topic
                    ):
                        destroyed_stores = self._state_manager.destroy_partition_state(
                            stream_id=stream_id,
                            partition=tp.partition,
                        )
                        logger.critical(
                            "DESTRUCTIVE STATE RECOVERY: consumer group offset %s "
                            "for topic %s[%s] is below the broker low watermark %s "
                            "(high watermark %s). Local state for stream %s[%s] "
                            "has been deleted for stores %s because "
                            "`auto_recover_from_source_offset_out_of_range` is True. "
                            "Source consumption will resume from offset %s according "
                            "to `state_recovery_offset_reset=%s`. This recovery "
                            "necessarily loses state/source history before that "
                            "offset. To avoid automatic state deletion, set "
                            "`auto_recover_from_source_offset_out_of_range=False` "
                            "and manually reset the consumer group offset plus "
                            "clear/rebuild local state, or start with a new consumer "
                            "group/state directory.",
                            tp.offset,
                            tp.topic,
                            tp.partition,
                            lowwater,
                            highwater,
                            stream_id,
                            tp.partition,
                            destroyed_stores or "<no persisted stores>",
                            source_offset_target,
                            source_offset_reset,
                        )

                    committed_offsets[tp.partition][tp.topic] = recovery_offset_target
                    self._consumer.seek(
                        TopicPartition(
                            topic=tp.topic,
                            partition=tp.partition,
                            offset=source_offset_target,
                        )
                    )
                    # Preserve the effective starting offset for buffer initialization
                    # while Kafka's live consumer position may still be unknown.
                    assigned_source_tps[
                        (tp.topic, tp.partition)
                    ].offset = source_offset_target
                    self._processing_context.store_offset_reset(
                        topic=tp.topic,
                        partition=tp.partition,
                        offset=source_offset_target,
                    )
                else:
                    committed_offsets[tp.partition][tp.topic] = tp.offset

            # Match the assigned TP with a stream ID via DataFrameRegistry
            for tp in non_changelog_tps:
                stream_ids = self._dataframe_registry.get_stream_ids(
                    topic_name=tp.topic
                )
                # Assign store partitions for the given stream ids
                for stream_id in stream_ids:
                    self._state_manager.on_partition_assign(
                        stream_id=stream_id,
                        partition=tp.partition,
                        committed_offsets=committed_offsets[tp.partition],
                    )

        # Resume any data partition left paused by a previous recovery generation
        # that this rebalance reassigned without (re)triggering a recovery check
        # (e.g. a consumer that now holds only stateless partitions). Without this,
        # such a partition can stay paused indefinitely. No-op during active
        # recovery or when no state recovery is in play.
        self._state_manager.resume_reassigned_data_partitions(topic_partitions)
        self._run_tracker.timeout_refresh()

    def _on_revoke(self, _, topic_partitions: List[TopicPartition]):
        """
        Revoke partitions from consumer and state
        """
        # Commit everything processed so far unless the application is closing
        # because of the unhandled exception.
        # In this case, we should drop the checkpoint and let another consumer
        # pick up from the latest one
        logger.debug("Rebalancing: revoking partitions")
        try:
            if self._failed:
                logger.warning(
                    "Application is stopping due to failure, "
                    "latest checkpoint will not be committed."
                )
            else:
                self._processing_context.commit_checkpoint(force=True, revoking=True)
        finally:
            # Always release the RocksDB store locks (and clear backpressure),
            # even if the bounded revoke commit exhausted its budget and raised:
            # otherwise the lock leaks and the incoming owner livelocks trying to
            # open the same partition (the contention this branch fixes). The
            # revoke commit is already bounded, so at worst this runs a little
            # later, never not-at-all.
            self._revoke_state_partitions(topic_partitions=topic_partitions)
            self._consumer.reset_backpressure()

    def _on_lost(self, _, topic_partitions: List[TopicPartition]):
        """
        Dropping lost partitions from consumer and state
        """
        logger.debug("Rebalancing: dropping lost partitions")

        self._revoke_state_partitions(topic_partitions=topic_partitions)
        self._consumer.reset_backpressure()

    def _revoke_state_partitions(self, topic_partitions: List[TopicPartition]):
        non_changelog_topics = self._topic_manager.non_changelog_topics
        non_changelog_tps = [
            tp for tp in topic_partitions if tp.topic in non_changelog_topics
        ]
        for tp in non_changelog_tps:
            self._processing_context.discard_offset_reset(tp.topic, tp.partition)
            if self._state_manager.stores:
                stream_ids = self._dataframe_registry.get_stream_ids(
                    topic_name=tp.topic
                )
                for stream_id in stream_ids:
                    self._state_manager.on_partition_revoke(
                        stream_id=stream_id, partition=tp.partition
                    )

    def _setup_signal_handlers(self):
        signal.signal(signal.SIGINT, self._on_sigint)
        signal.signal(signal.SIGTERM, self._on_sigterm)

    def _on_sigint(self, *_):
        # Re-install the default SIGINT handler so doing Ctrl+C twice
        # raises KeyboardInterrupt
        signal.signal(signal.SIGINT, signal.default_int_handler)
        logger.debug("Received SIGINT, stopping the processing loop")
        self.stop()

    def _on_sigterm(self, *_):
        logger.debug("Received SIGTERM, stopping the processing loop")
        self.stop()


class ApplicationConfig(BaseSettings):
    """
    Immutable object holding the application configuration

    For details see :class:`quixstreams.Application`
    """

    model_config = SettingsConfigDict(
        frozen=True,
        revalidate_instances="always",
        alias_generator=AliasGenerator(
            # used during model_dumps
            serialization_alias=lambda field_name: field_name.replace("_", "."),
        ),
    )

    broker_address: ConnectionConfig
    consumer_group: str
    consumer_group_prefix: str
    auto_offset_reset: AutoOffsetReset = "latest"
    commit_interval: float = 5.0
    commit_every: int = 0
    producer_extra_config: dict = Field(default_factory=dict)
    consumer_extra_config: dict = Field(default_factory=dict)
    processing_guarantee: ProcessingGuarantee = "at-least-once"
    consumer_poll_timeout: float = 1.0
    producer_poll_timeout: float = 0.0
    auto_create_topics: bool = True
    internal_topic_prefix: str = ""
    request_timeout: float = 30
    topic_create_timeout: float = 60
    state_dir: Path = Path("state")
    rocksdb_options: Optional[RocksDBOptionsType] = None
    use_changelog_topics: bool = True
    auto_recover_from_source_offset_out_of_range: bool = True
    state_recovery_offset_reset: StateRecoveryOffsetReset = "earliest"
    max_partition_buffer_size: int = 10000

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: Type[PydanticBaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> Tuple[PydanticBaseSettingsSource, ...]:
        """
        Included to ignore reading/setting values from the environment
        """
        return (init_settings,)

    def copy(self, **kwargs) -> "ApplicationConfig":
        """
        Update the application config and return a copy
        """
        copy = self.model_copy(update=kwargs)
        copy.model_validate(copy, strict=True)
        return copy

    @property
    def flush_timeout(self) -> float:
        # float(): librdkafka also accepts config values as strings
        return (
            float(
                self.consumer_extra_config.get(
                    "max.poll.interval.ms", _default_max_poll_interval_ms
                )
            )
            / 1000
        )  # convert to seconds

    @property
    def revoke_flush_timeout(self) -> float:
        return self.flush_timeout * _REVOKE_FLUSH_FRACTION

    @property
    def transaction_timeout(self) -> float:
        return (
            float(
                self.producer_extra_config.get(
                    "transaction.timeout.ms", _default_transaction_timeout_ms
                )
            )
            / 1000
        )  # convert to seconds

    @property
    def exactly_once(self) -> bool:
        return self.processing_guarantee == "exactly-once"


def resolve_transactional_id(transactional_id: Optional[str], prefix: str) -> str:
    """
    Utility function to resolve the transactional.id based
    on existing config and provided prefix.
    """
    transactional_id = transactional_id or str(uuid.uuid4())
    return f"{prefix}-{transactional_id}" if prefix else transactional_id
