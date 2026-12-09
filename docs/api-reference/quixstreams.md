<a id="quixstreams"></a>

## quixstreams

<a id="quixstreams.logging"></a>

## quixstreams.logging

<a id="quixstreams.logging.configure_logging"></a>

#### configure\_logging

```python
def configure_logging(loglevel: Optional[Union[int, LogLevel]],
                      name: str = LOGGER_NAME,
                      pid: bool = False) -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/logging.py#L99)

Configure "quixstreams" logger.

>***NOTE:*** If "quixstreams" logger already has pre-defined handlers
(e.g. logging has already been configured via `logging`, or the function
is called twice), it will skip configuration and return `False`.

**Arguments**:

- `loglevel`: a valid log level as a string or None.
If None passed, this function is no-op and no logging will be configured.
- `name`: the log name included in the output
- `pid`: if True include the process PID in the logs

**Returns**:

True if logging config has been updated, otherwise False.

<a id="quixstreams.error_callbacks"></a>

## quixstreams.error\_callbacks

<a id="quixstreams.platforms"></a>

## quixstreams.platforms

<a id="quixstreams.platforms.quix.config"></a>

## quixstreams.platforms.quix.config

<a id="quixstreams.platforms.quix.config.strip_workspace_id_prefix"></a>

#### strip\_workspace\_id\_prefix

```python
def strip_workspace_id_prefix(workspace_id: str, s: str) -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L44)

Remove the workspace ID from a given string if it starts with it.

Only used for consumer groups.

**Arguments**:

- `workspace_id`: the workspace id
- `s`: the string to append to

**Returns**:

the string with workspace_id prefix removed

<a id="quixstreams.platforms.quix.config.prepend_workspace_id"></a>

#### prepend\_workspace\_id

```python
def prepend_workspace_id(workspace_id: str, s: str) -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L57)

Add the workspace ID as a prefix to a given string if it does not have it.

Only used for consumer groups.

**Arguments**:

- `workspace_id`: the workspace id
- `s`: the string to append to

**Returns**:

the string with workspace_id prepended

<a id="quixstreams.platforms.quix.config.QuixApplicationConfig"></a>

### QuixApplicationConfig

```python
@dataclasses.dataclass
class QuixApplicationConfig()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L71)

A convenience container class for Quix Application configs.

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder"></a>

### QuixKafkaConfigsBuilder

```python
class QuixKafkaConfigsBuilder()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L81)

Retrieves all the necessary information from the Quix API and builds all the
objects required to connect a confluent-kafka client to the Quix Platform.

If not executed within the Quix platform directly, you must provide a Quix
"streaming" (aka "sdk") token, or Personal Access Token.

Ideally you also know your workspace name or id. If not, you can search for it
using a known topic name, but note the search space is limited to the access level
of your token.

It also currently handles the app_auto_create_topics setting for Quix Applications.

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.__init__"></a>

#### QuixKafkaConfigsBuilder.\_\_init\_\_

```python
def __init__(quix_portal_api_service: QuixPortalApiService,
             workspace_id: Optional[str] = None,
             timeout: float = 30,
             topic_create_timeout: float = 60)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L96)

**Arguments**:

- `quix_portal_api_service`: A QuixPortalApiService instance
- `workspace_id`: A valid Quix Workspace ID (else searched for)

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.from_credentials"></a>

#### QuixKafkaConfigsBuilder.from\_credentials

```python
@classmethod
def from_credentials(
        cls,
        quix_sdk_token: str,
        quix_portal_api: str,
        workspace_id: Optional[str] = None,
        timeout: float = 30,
        topic_create_timeout: float = 60) -> "QuixKafkaConfigsBuilder"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L127)

Initialize class using the quix_sdk_token and quix_portal_api params.

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.convert_topic_response"></a>

#### QuixKafkaConfigsBuilder.convert\_topic\_response

```python
@classmethod
def convert_topic_response(cls, api_response: dict) -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L189)

Converts a GET or POST ("create") topic API response to a Topic object

**Arguments**:

- `api_response`: the dict response from a get or create topic call

**Returns**:

a corresponding Topic object

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.strip_workspace_id_prefix"></a>

#### QuixKafkaConfigsBuilder.strip\_workspace\_id\_prefix

```python
def strip_workspace_id_prefix(s: str) -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L222)

Remove the workspace ID from a given string if it starts with it.

Only used for consumer groups.

**Arguments**:

- `s`: the string to append to

**Returns**:

the string with workspace_id prefix removed

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.prepend_workspace_id"></a>

#### QuixKafkaConfigsBuilder.prepend\_workspace\_id

```python
def prepend_workspace_id(s: str) -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L233)

Add the workspace ID as a prefix to a given string if it does not have it.

Only used for consumer groups.

**Arguments**:

- `s`: the string to append to

**Returns**:

the string with workspace_id prepended

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.search_for_workspace"></a>

#### QuixKafkaConfigsBuilder.search\_for\_workspace

```python
def search_for_workspace(workspace_name_or_id: Optional[str] = None,
                         timeout: Optional[float] = None) -> Optional[dict]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L244)

Search for a workspace given an expected workspace name or id.

**Arguments**:

- `workspace_name_or_id`: the expected name or id of a workspace
- `timeout`: response timeout (seconds); Default 30

**Returns**:

the workspace data dict if search success, else None

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.get_workspace_info"></a>

#### QuixKafkaConfigsBuilder.get\_workspace\_info

```python
def get_workspace_info(known_workspace_topic: Optional[str] = None,
                       timeout: Optional[float] = None) -> dict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L287)

Queries for workspace data from the Quix API, regardless of instance cache,

and updates instance attributes from query result.

**Arguments**:

- `known_workspace_topic`: a topic you know to exist in some workspace
- `timeout`: response timeout (seconds); Default 30

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.search_workspace_for_topic"></a>

#### QuixKafkaConfigsBuilder.search\_workspace\_for\_topic

```python
def search_workspace_for_topic(
        workspace_id: str,
        topic: str,
        timeout: Optional[float] = None) -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L316)

Search through all the topics in the given workspace id to see if there is a

match with the provided topic.

**Arguments**:

- `workspace_id`: the workspace to search in
- `topic`: the topic to search for
- `timeout`: response timeout (seconds); Default 30

**Returns**:

the workspace_id if success, else None

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.search_for_topic_workspace"></a>

#### QuixKafkaConfigsBuilder.search\_for\_topic\_workspace

```python
def search_for_topic_workspace(
        topic: Optional[str],
        timeout: Optional[float] = None) -> Optional[dict]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L339)

Find what workspace a topic belongs to.

If there is only one workspace altogether, it is assumed to be the workspace.
More than one means each workspace will be searched until the first hit.

**Arguments**:

- `topic`: the topic to search for
- `timeout`: response timeout (seconds); Default 30

**Returns**:

workspace data dict if topic search success, else None

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.create_topic"></a>

#### QuixKafkaConfigsBuilder.create\_topic

```python
def create_topic(topic: Topic, timeout: Optional[float] = None) -> dict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L370)

The actual API call to create the topic.

**Arguments**:

- `topic`: a Topic instance
- `timeout`: response timeout (seconds); Default 30

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.get_or_create_topic"></a>

#### QuixKafkaConfigsBuilder.get\_or\_create\_topic

```python
def get_or_create_topic(topic: Topic, timeout: Optional[float] = None) -> dict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L406)

Get or create topics in a Quix cluster as part of initializing the Topic

object to obtain the true topic name.

**Arguments**:

- `topic`: a `Topic` object
- `timeout`: response timeout (seconds); Default 30
marked as "Ready" (and thus ready to produce to/consume from).

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.wait_for_topic_ready_statuses"></a>

#### QuixKafkaConfigsBuilder.wait\_for\_topic\_ready\_statuses

```python
def wait_for_topic_ready_statuses(topics: List[Topic],
                                  timeout: Optional[float] = None,
                                  finalize_timeout: Optional[float] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L434)

After the broker acknowledges topics for creation, they will be in a

"Creating" status; they not usable until they are set to a status of "Ready".

This blocks until all topics are marked as "Ready" or the timeout is hit.

**Arguments**:

- `topics`: a list of `Topic` objects
- `timeout`: response timeout (seconds); Default 30
- `finalize_timeout`: topic finalization timeout (seconds); Default 60
marked as "Ready" (and thus ready to produce to/consume from).

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.get_topic"></a>

#### QuixKafkaConfigsBuilder.get\_topic

```python
def get_topic(topic: Topic, timeout: Optional[float] = None) -> dict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L477)

return the topic ID (the actual cluster topic name) if it exists, else raise

**Arguments**:

- `topic`: The Topic to get
- `timeout`: response timeout (seconds); Default 30

**Raises**:

- `QuixApiRequestFailure`: when topic does not exist

**Returns**:

response dict of the topic info if topic found, else None

<a id="quixstreams.platforms.quix.config.QuixKafkaConfigsBuilder.get_application_config"></a>

#### QuixKafkaConfigsBuilder.get\_application\_config

```python
def get_application_config(consumer_group_id: str) -> QuixApplicationConfig
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/config.py#L509)

Get all the necessary attributes for an Application to run on Quix Cloud.

**Arguments**:

- `consumer_group_id`: consumer group id, if needed

**Returns**:

a QuixApplicationConfig instance

<a id="quixstreams.platforms.quix.env"></a>

## quixstreams.platforms.quix.env

<a id="quixstreams.platforms.quix.env.QuixEnvironment"></a>

### QuixEnvironment

```python
class QuixEnvironment()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/env.py#L7)

A class to access various Quix Streams environment variables

<a id="quixstreams.platforms.quix.env.QuixEnvironment.SDK_TOKEN"></a>

#### SDK\_TOKEN

noqa: S105

<a id="quixstreams.platforms.quix.env.QuixEnvironment.STATE_PATH"></a>

#### STATE\_PATH

Set by Quix platform

<a id="quixstreams.platforms.quix.env.QuixEnvironment.STATE_DIR"></a>

#### STATE\_DIR

User override

<a id="quixstreams.platforms.quix.env.QuixEnvironment.state_management_enabled"></a>

#### QuixEnvironment.state\_management\_enabled

```python
@property
def state_management_enabled() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/env.py#L23)

Check whether "State management" is enabled for the current deployment

**Returns**:

True if state management is enabled, otherwise False

<a id="quixstreams.platforms.quix.env.QuixEnvironment.deployment_id"></a>

#### QuixEnvironment.deployment\_id

```python
@property
def deployment_id() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/env.py#L31)

Return current Quix deployment id.

This variable is meant to be set only by Quix Platform and only
when the application is deployed.

**Returns**:

deployment id or None

<a id="quixstreams.platforms.quix.env.QuixEnvironment.workspace_id"></a>

#### QuixEnvironment.workspace\_id

```python
@property
def workspace_id() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/env.py#L43)

Return Quix workspace id if set

**Returns**:

workspace id or None

<a id="quixstreams.platforms.quix.env.QuixEnvironment.state_dir"></a>

#### QuixEnvironment.state\_dir

```python
@property
def state_dir() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/env.py#L51)

Return application state directory on Quix.

Checks Quix__Deployment__State__Path first (set by platform),
then falls back to Quix__State__Dir (deprecated user override).

**Returns**:

path to state dir

<a id="quixstreams.platforms.quix.env.QuixEnvironment.portal_api"></a>

#### QuixEnvironment.portal\_api

```python
@property
def portal_api() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/env.py#L69)

Quix Portal API URL

<a id="quixstreams.platforms.quix.env.QuixEnvironment.broker_address"></a>

#### QuixEnvironment.broker\_address

```python
@property
def broker_address() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/env.py#L76)

Kafka broker address

<a id="quixstreams.platforms.quix.env.QuixEnvironment.sdk_token"></a>

#### QuixEnvironment.sdk\_token

```python
@property
def sdk_token() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/env.py#L83)

Quix SDK token

<a id="quixstreams.platforms.quix.env.QuixEnvironment.consumer_group"></a>

#### QuixEnvironment.consumer\_group

```python
@property
def consumer_group() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/env.py#L90)

Kafka consumer group

<a id="quixstreams.platforms.quix.checks"></a>

## quixstreams.platforms.quix.checks

<a id="quixstreams.platforms.quix.checks.is_quix_deployment"></a>

#### is\_quix\_deployment

```python
def is_quix_deployment() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/checks.py#L11)

Check if the current deployment is a Quix deployment.

<a id="quixstreams.platforms.quix.checks.check_state_management_enabled"></a>

#### check\_state\_management\_enabled

```python
def check_state_management_enabled() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/checks.py#L18)

Check if State Management feature is enabled for the current deployment on
Quix platform.

If it's disabled, the warning will be logged.

<a id="quixstreams.platforms.quix.checks.check_state_dir"></a>

#### check\_state\_dir

```python
def check_state_dir(state_dir: Path) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/checks.py#L36)

Check if Application "state_dir" matches the state dir on Quix platform.

If it doesn't match, the warning will be logged.

**Arguments**:

- `state_dir`: application state_dir path

<a id="quixstreams.platforms.quix"></a>

## quixstreams.platforms.quix

<a id="quixstreams.platforms.quix.api"></a>

## quixstreams.platforms.quix.api

<a id="quixstreams.platforms.quix.api.retry_on_connection_error"></a>

#### retry\_on\_connection\_error

```python
def retry_on_connection_error(max_retries: int = 5, base_delay: float = 1.0)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/api.py#L23)

Retry decorator for httpx connection errors with exponential backoff.

**Arguments**:

- `max_retries`: Maximum number of retry attempts (default: 5)
- `base_delay`: Base delay in seconds for exponential backoff (default: 1.0)

<a id="quixstreams.platforms.quix.api.QuixPortalApiService"></a>

### QuixPortalApiService

```python
class QuixPortalApiService()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/api.py#L55)

A light wrapper around the Quix Portal Api. If used in the Quix Platform, it will
use that workspaces auth token and portal endpoint, else you must provide it.

Function names closely reflect the respective API endpoint,
each starting with the method [GET, POST, etc.] followed by the endpoint path.

Results will be returned in the form of request's Response.json(), unless something
else is required. Non-200's will raise exceptions.

See the swagger documentation for more info about the endpoints.

<a id="quixstreams.platforms.quix.api.QuixPortalApiService.get_workspace_certificate"></a>

#### QuixPortalApiService.get\_workspace\_certificate

```python
@retry_on_connection_error()
def get_workspace_certificate(workspace_id: Optional[str] = None,
                              timeout: float = 30) -> Optional[bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/api.py#L128)

Get a workspace TLS certificate if available.

Returns `None` if certificate is not specified.

**Arguments**:

- `workspace_id`: workspace id, optional
- `timeout`: request timeout; Default 30

**Returns**:

certificate as bytes if present, or None

<a id="quixstreams.platforms.quix.exceptions"></a>

## quixstreams.platforms.quix.exceptions

<a id="quixstreams.platforms.quix.topic_manager"></a>

## quixstreams.platforms.quix.topic\_manager

<a id="quixstreams.platforms.quix.topic_manager.QuixTopicManager"></a>

### QuixTopicManager

```python
class QuixTopicManager(TopicManager)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/topic_manager.py#L16)

The source of all topic management with quixstreams.

This is specifically for Applications using the Quix Cloud.

Generally initialized and managed automatically by a Quix Application,
but allows a user to work with it directly when needed, such as using it alongside
a plain `Producer` to create its topics.

See methods for details.

<a id="quixstreams.platforms.quix.topic_manager.QuixTopicManager.__init__"></a>

#### QuixTopicManager.\_\_init\_\_

```python
def __init__(topic_admin: TopicAdmin,
             consumer_group: str,
             quix_config_builder: QuixKafkaConfigsBuilder,
             timeout: float = 30,
             create_timeout: float = 60,
             auto_create_topics: bool = True)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/topic_manager.py#L37)

**Arguments**:

- `topic_admin`: an `Admin` instance
- `quix_config_builder`: A QuixKafkaConfigsBuilder instance, else one is
generated for you.
- `timeout`: response timeout (seconds)
- `create_timeout`: timeout for topic creation

<a id="quixstreams.platforms.quix.topic_manager.QuixTopicManager.stream_id_from_topics"></a>

#### QuixTopicManager.stream\_id\_from\_topics

```python
def stream_id_from_topics(topics: Sequence[Topic]) -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/platforms/quix/topic_manager.py#L64)

Generate a stream_id by combining names of the provided topics.

<a id="quixstreams.dataframe.registry"></a>

## quixstreams.dataframe.registry

<a id="quixstreams.dataframe.registry.DataFrameRegistry"></a>

### DataFrameRegistry

```python
class DataFrameRegistry()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L16)

Helps manage multiple `StreamingDataFrames` (multi-topic `Applications`)
and their respective repartitions.

<a id="quixstreams.dataframe.registry.DataFrameRegistry.requires_time_alignment"></a>

#### DataFrameRegistry.requires\_time\_alignment

```python
@property
def requires_time_alignment() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L33)

Check if registered StreamingDataFrames require topics to be read in timestamp-aligned way.
That's normally required for the operations like `.concat()` and joins.

<a id="quixstreams.dataframe.registry.DataFrameRegistry.consumer_topics"></a>

#### DataFrameRegistry.consumer\_topics

```python
@property
def consumer_topics() -> list[Topic]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L41)

**Returns**:

a list of Topics a consumer should subscribe to.

<a id="quixstreams.dataframe.registry.DataFrameRegistry.register_root"></a>

#### DataFrameRegistry.register\_root

```python
def register_root(dataframe: "StreamingDataFrame")
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L47)

Register a StreamingDataFrame to process data from the topic.

The provided SDF must belong to exactly one topic.
Only one SDF can be registered for the given topic.

**Arguments**:

- `dataframe`: StreamingDataFrame instance

<a id="quixstreams.dataframe.registry.DataFrameRegistry.register_groupby"></a>

#### DataFrameRegistry.register\_groupby

```python
def register_groupby(source_sdf: "StreamingDataFrame",
                     new_sdf: "StreamingDataFrame",
                     register_new_root: bool = True)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L73)

Register a "groupby" SDF, which is one generated with `SDF.group_by()`.

**Arguments**:

- `source_sdf`: the SDF used by `sdf.group_by()`
- `new_sdf`: the SDF generated by `sdf.group_by()`.
- `register_new_root`: whether to register the new SDF as a root SDF.

<a id="quixstreams.dataframe.registry.DataFrameRegistry.compose_all"></a>

#### DataFrameRegistry.compose\_all

```python
def compose_all(
        sink: Optional[VoidExecutor] = None) -> dict[str, VoidExecutor]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L109)

Composes all the Streams and returns a dict of format {<topic>: <VoidExecutor>}

**Arguments**:

- `sink`: callable to accumulate the results of the execution, optional.

**Returns**:

a {topic_name: composed} dict, where composed is a callable

<a id="quixstreams.dataframe.registry.DataFrameRegistry.register_stream_id"></a>

#### DataFrameRegistry.register\_stream\_id

```python
def register_stream_id(stream_id: str, topic_names: list[str])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L127)

Register a mapping between the stream_id and topic names.

This mapping is later used to match topics to state stores
during assignment and commits.

The same stream id can be registered multiple times.

**Arguments**:

- `stream_id`: stream id of StreamingDataFrame
- `topic_names`: list of topics to map the stream id with

<a id="quixstreams.dataframe.registry.DataFrameRegistry.get_stream_ids"></a>

#### DataFrameRegistry.get\_stream\_ids

```python
def get_stream_ids(topic_name: str) -> list[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L141)

Get a list of stream ids for the given topic name

**Arguments**:

- `topic_name`: a name of the topic

**Returns**:

a list of stream ids

<a id="quixstreams.dataframe.registry.DataFrameRegistry.get_topics_for_stream_id"></a>

#### DataFrameRegistry.get\_topics\_for\_stream\_id

```python
def get_topics_for_stream_id(stream_id: str) -> list[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L150)

Get a list of topics for the given stream id.

**Arguments**:

- `stream_id`: stream id

**Returns**:

a list of topic names

<a id="quixstreams.dataframe.registry.DataFrameRegistry.require_time_alignment"></a>

#### DataFrameRegistry.require\_time\_alignment

```python
def require_time_alignment()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/registry.py#L166)

Require the time alignment for the topology.

This flag is set by individual StreamingDataFrames when certain operations like
.concat() or joins are triggered, and it will inform the application to consume
messages in the timestamp-aligned way for the correct processing.

<a id="quixstreams.dataframe.dataframe"></a>

## quixstreams.dataframe.dataframe

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame"></a>

### StreamingDataFrame

```python
class StreamingDataFrame()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L96)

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

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.stream_id"></a>

#### StreamingDataFrame.stream\_id

```python
@property
def stream_id() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L181)

An identifier of the data stream this StreamingDataFrame
manipulates in the application.

It is used as a common prefix for state stores and group-by topics.
A new `stream_id` is set when StreamingDataFrames are merged via `.merge()`
or grouped via `.group_by()`.

StreamingDataFrames with different `stream_id` cannot access the same state stores.

By default, a topic name or a combination of topic names are used as `stream_id`.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.apply"></a>

#### StreamingDataFrame.apply

```python
def apply(func: Union[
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
          metadata: bool = False) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L240)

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

**Arguments**:

- `func`: a function to apply
- `stateful`: if `True`, the function will be provided with a second argument
of type `State` to perform stateful operations.
- `expand`: if True, expand the returned iterable into individual values
downstream. If returned value is not iterable, `TypeError` will be raised.
Default - `False`.
- `metadata`: if True, the callback will receive key, timestamp and headers
along with the value.
Default - `False`.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.update"></a>

#### StreamingDataFrame.update

```python
def update(func: Union[
    UpdateCallback,
    UpdateCallbackStateful,
    UpdateWithMetadataCallback,
    UpdateWithMetadataCallbackStateful,
],
           *,
           stateful: bool = False,
           metadata: bool = False) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L344)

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

**Arguments**:

- `func`: function to update value
- `stateful`: if `True`, the function will be provided with a second argument
of type `State` to perform stateful operations.
- `metadata`: if True, the callback will receive key, timestamp and headers
along with the value.
Default - `False`.

**Returns**:

the updated StreamingDataFrame instance (reassignment NOT required).

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.filter"></a>

#### StreamingDataFrame.filter

```python
def filter(func: Union[
    FilterCallback,
    FilterCallbackStateful,
    FilterWithMetadataCallback,
    FilterWithMetadataCallbackStateful,
],
           *,
           stateful: bool = False,
           metadata: bool = False) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L447)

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

**Arguments**:

- `func`: function to filter value
- `stateful`: if `True`, the function will be provided with second argument
of type `State` to perform stateful operations.
- `metadata`: if True, the callback will receive key, timestamp and headers
along with the value.
Default - `False`.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.group_by"></a>

#### StreamingDataFrame.group\_by

```python
def group_by(key: Union[str, Callable[[Any], Any]],
             name: Optional[str] = None,
             value_deserializer: DeserializerType = "json",
             key_deserializer: DeserializerType = "json",
             value_serializer: SerializerType = "json",
             key_serializer: SerializerType = "json") -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L532)

"Groups" messages by re-keying them via the provided group_by operation

on their message values.

This enables things like aggregations on messages with non-matching keys.

You can provide a column name (uses the column's value) or a custom function
to generate this new key.

`.groupby()` can only be performed once per `StreamingDataFrame` instance.

>**NOTE:** group_by generates a new topic with the `"repartition__"` prefix
    that copies the settings of original topics.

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

**Arguments**:

- `key`: how the new key should be generated from the message value;
requires a column name (string) or a callable that takes the message value.
- `name`: a name for the op (must be unique per group-by), required if `key`
is a custom callable.
- `value_deserializer`: a deserializer type for values; default - JSON
- `key_deserializer`: a deserializer type for keys; default - JSON
- `value_serializer`: a serializer type for values; default - JSON
- `key_serializer`: a serializer type for keys; default - JSON

**Returns**:

a clone with this operation added (assign to keep its effect).

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.contains"></a>

#### StreamingDataFrame.contains

```python
def contains(keys: Union[str, list[str]]) -> StreamingSeries
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L646)

Check if keys are present in the Row value.

Example Snippet:

```python
# Add new column 'has_column' which contains a boolean indicating
# the presence of 'column_x' and `column_y`

sdf = StreamingDataFrame()
sdf['has_column_A'] = sdf.contains('column_a')
sdf['has_column_X_Y'] = sdf.contains(['column_x', 'column_y'])
```

**Arguments**:

- `keys`: column names to check.

**Returns**:

a Column object that evaluates to True if the keys are present
or False otherwise.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.to_topic"></a>

#### StreamingDataFrame.to\_topic

```python
def to_topic(
        topic: Union[Topic, Callable[[Any, Any, int, Any], Topic]],
        key: Optional[Callable[[Any], Any]] = None) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L690)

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

**Arguments**:

- `topic`: instance of `Topic` or a callable that returns a `Topic`.
If a callable is provided, it will receive four arguments:
value, key, timestamp, and headers of the current message.
The callable must return a `Topic` object.
**Important**: We recommend declaring all `Topic` instances before
staring the application instead of creating them dynamically
within the passed callback. Creating topics dynamically can lead
to accidentally creating numerous topics and
saturating the broker's partitions limits.
- `key`: a callable to generate a new message key, optional.
If passed, the return type of this callable must be serializable
by `key_serializer` defined for this Topic object.
By default, the current message key will be used.

**Returns**:

the updated StreamingDataFrame instance (reassignment NOT required).

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.set_timestamp"></a>

#### StreamingDataFrame.set\_timestamp

```python
def set_timestamp(
        func: Callable[[Any, Any, int, Any], int]) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L759)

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

**Arguments**:

- `func`: callable accepting the current value, key, timestamp, and headers.
It's expected to return a new timestamp as integer in milliseconds.

**Returns**:

a new StreamingDataFrame instance

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.set_headers"></a>

#### StreamingDataFrame.set\_headers

```python
def set_headers(
    func: Callable[
        [Any, Any, int, HeadersTuples],
        HeadersTuples,
    ]
) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L802)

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

**Arguments**:

- `func`: callable accepting the current value, key, timestamp, and headers.
It's expected to return a new set of headers
as a collection of (header, value) tuples.

**Returns**:

a new StreamingDataFrame instance

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.print"></a>

#### StreamingDataFrame.print

```python
def print(pretty: bool = True, metadata: bool = False) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L853)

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

**Arguments**:

- `pretty`: Whether to use "pprint" formatting, which uses new-lines and
indents for easier console reading (but might be worse for log parsing).
- `metadata`: Whether to additionally print the key, timestamp, and headers

**Returns**:

the updated StreamingDataFrame instance (reassignment NOT required).

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.print_table"></a>

#### StreamingDataFrame.print\_table

```python
def print_table(
        size: int = 5,
        title: Optional[str] = None,
        metadata: bool = True,
        timeout: float = 5.0,
        live: bool = DEFAULT_LIVE,
        live_slowdown: float = DEFAULT_LIVE_SLOWDOWN,
        columns: Optional[List[str]] = None,
        column_widths: Optional[dict[str,
                                     int]] = None) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L899)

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

**Arguments**:

- `size`: Maximum number of records to display in the table. Default: 5
- `title`: Optional title for the table
- `metadata`: Whether to include message metadata (_key, _timestamp) columns.
Default: True
- `timeout`: Time in seconds to wait for table to fill up before printing
an incomplete table. Only relevant for non-interactive environments
(e.g. output redirected to a file). Default: 5.0
- `live`: Whether to print the table in real-time if possible.
If real-time printing is not possible, the table will be printed
in non-interactive mode. Default: True
- `live_slowdown`: Time in seconds to wait between live table updates.
Increase this value if the table updates too quickly.
Default: 0.5 seconds.
- `columns`: Optional list of columns to display. If not provided,
all columns will be displayed. Pass empty list to display only metadata.
- `column_widths`: Optional dictionary mapping column names to their desired
widths in characters. If not provided, column widths will be determined
automatically based on content. Example: {"name": 20, "id": 10}

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.compose"></a>

#### StreamingDataFrame.compose

```python
def compose(sink: Optional[VoidExecutor] = None) -> dict[str, VoidExecutor]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1015)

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

**Arguments**:

- `sink`: callable to accumulate the results of the execution, optional.

**Returns**:

a function that accepts "value"
and returns a result of StreamingDataFrame

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.test"></a>

#### StreamingDataFrame.test

```python
def test(value: Any,
         key: Any = b"key",
         timestamp: int = 0,
         headers: Optional[Any] = None,
         ctx: Optional[MessageContext] = None,
         topic: Optional[Topic] = None) -> List[Any]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1049)

A shorthand to test `StreamingDataFrame` with provided value

and `MessageContext`.

**Arguments**:

- `value`: value to pass through `StreamingDataFrame`
- `key`: key to pass through `StreamingDataFrame`
- `timestamp`: timestamp to pass through `StreamingDataFrame`
- `ctx`: instance of `MessageContext`, optional.
Provide it if the StreamingDataFrame instance calls `to_topic()`,
has stateful functions or windows.
Default - `None`.
- `topic`: optionally, a topic branch to test with

**Returns**:

result of `StreamingDataFrame`

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.tumbling_window"></a>

#### StreamingDataFrame.tumbling\_window

```python
def tumbling_window(
    duration_ms: Union[int, timedelta],
    grace_ms: Union[int, timedelta] = 0,
    name: Optional[str] = None,
    on_late: Optional[WindowOnLateCallback] = None,
    before_update: Optional[WindowBeforeUpdateCallback] = None,
    after_update: Optional[WindowAfterUpdateCallback] = None
) -> TumblingTimeWindowDefinition
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1088)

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

**Arguments**:

- `duration_ms`: The length of each window.
Can be specified as either an `int` representing milliseconds or a
`timedelta` object.
>***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
value.
- `grace_ms`: The grace period for data arrival.
It allows late-arriving data (data arriving after the window
has theoretically closed) to be included in the window.
Can be specified as either an `int` representing milliseconds
or as a `timedelta` object.
>***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
value.
- `name`: The unique identifier for the window. If not provided, it will be
automatically generated based on the window's properties.
- `on_late`: an optional callback to react on late records in windows and
to configure the logging of such events.
If the callback returns `True`, the message about a late record will be logged
(default behavior).
Otherwise, no message will be logged.
- `before_update`: an optional callback to trigger early window expiration
before the window is updated.
The callback receives `aggregated` (current aggregated value or default/None),
`value`, `key`, `timestamp`, and `headers`.
If it returns `True`, the window will be expired immediately.
Default - `None`.
- `after_update`: an optional callback to trigger early window expiration
after the window is updated.
The callback receives `aggregated` (updated aggregated value), `value`, `key`,
`timestamp`, and `headers`.
If it returns `True`, the window will be expired immediately.
Default - `None`.

**Returns**:

`TumblingTimeWindowDefinition` instance representing the tumbling window
configuration.
This object can be further configured with aggregation functions
like `sum`, `count`, etc. applied to the StreamingDataFrame.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.tumbling_count_window"></a>

#### StreamingDataFrame.tumbling\_count\_window

```python
def tumbling_count_window(
        count: int,
        name: Optional[str] = None) -> TumblingCountWindowDefinition
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1195)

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

**Arguments**:

- `count`: The length of each window. The number of messages to include in the window.
- `name`: The unique identifier for the window. If not provided, it will be
automatically generated based on the window's properties.

**Returns**:

`TumblingCountWindowDefinition` instance representing the tumbling window
configuration.
This object can be further configured with aggregation functions
like `sum`, `count`, etc. applied to the StreamingDataFrame.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.hopping_window"></a>

#### StreamingDataFrame.hopping\_window

```python
def hopping_window(
    duration_ms: Union[int, timedelta],
    step_ms: Union[int, timedelta],
    grace_ms: Union[int, timedelta] = 0,
    name: Optional[str] = None,
    on_late: Optional[WindowOnLateCallback] = None,
    before_update: Optional[WindowBeforeUpdateCallback] = None,
    after_update: Optional[WindowAfterUpdateCallback] = None
) -> HoppingTimeWindowDefinition
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1245)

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

**Arguments**:

- `duration_ms`: The length of each window. It defines the time span for
which each window aggregates data.
Can be specified as either an `int` representing milliseconds
or a `timedelta` object.
>***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
value.
- `step_ms`: The step size for the window.
It determines how much each successive window moves forward in time.
Can be specified as either an `int` representing milliseconds
or a `timedelta` object.
>***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
value.
- `grace_ms`: The grace period for data arrival.
It allows late-arriving data to be included in the window,
even if it arrives after the window has theoretically moved forward.
Can be specified as either an `int` representing milliseconds
or a `timedelta` object.
>***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
value.
- `name`: The unique identifier for the window. If not provided, it will be
automatically generated based on the window's properties.
- `on_late`: an optional callback to react on late records in windows and
to configure the logging of such events.
If the callback returns `True`, the message about a late record will be logged
(default behavior).
Otherwise, no message will be logged.
- `before_update`: an optional callback to trigger early window expiration
before the window is updated.
The callback receives `aggregated` (current aggregated value or default/None),
`value`, `key`, `timestamp`, and `headers`.
If it returns `True`, the window will be expired immediately.
Default - `None`.
- `after_update`: an optional callback to trigger early window expiration
after the window is updated.
The callback receives `aggregated` (updated aggregated value), `value`, `key`,
`timestamp`, and `headers`.
If it returns `True`, the window will be expired immediately.
Default - `None`.

**Returns**:

`HoppingTimeWindowDefinition` instance representing the hopping
window configuration.
This object can be further configured with aggregation functions
like `sum`, `count`, etc. and applied to the StreamingDataFrame.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.hopping_count_window"></a>

#### StreamingDataFrame.hopping\_count\_window

```python
def hopping_count_window(
        count: int,
        step: int,
        name: Optional[str] = None) -> HoppingCountWindowDefinition
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1366)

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

**Arguments**:

- `count`: The length of each window. The number of messages to include in the window.
- `step`: The step size for the window. It determines the number of messages between windows.
A  sliding windows is the same as a hopping window with a step of 1 message.
- `name`: The unique identifier for the window. If not provided, it will be
automatically generated based on the window's properties.

**Returns**:

`HoppingCountWindowDefinition` instance representing the hopping
window configuration.
This object can be further configured with aggregation functions
like `sum`, `count`, etc. and applied to the StreamingDataFrame.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.sliding_window"></a>

#### StreamingDataFrame.sliding\_window

```python
def sliding_window(
    duration_ms: Union[int, timedelta],
    grace_ms: Union[int, timedelta] = 0,
    name: Optional[str] = None,
    on_late: Optional[WindowOnLateCallback] = None
) -> SlidingTimeWindowDefinition
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1423)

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

**Arguments**:

- `duration_ms`: The length of each window.
Can be specified as either an `int` representing milliseconds or a
`timedelta` object.
>***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
value.
- `grace_ms`: The grace period for data arrival.
It allows late-arriving data (data arriving after the window
has theoretically closed) to be included in the window.
Can be specified as either an `int` representing milliseconds
or as a `timedelta` object.
>***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
value.
- `name`: The unique identifier for the window. If not provided, it will be
automatically generated based on the window's properties.
- `on_late`: an optional callback to react on late records in windows and
to configure the logging of such events.
If the callback returns `True`, the message about a late record will be logged
(default behavior).
Otherwise, no message will be logged.

**Returns**:

`SlidingTimeWindowDefinition` instance representing the sliding window
configuration.
This object can be further configured with aggregation functions
like `sum`, `count`, etc. applied to the StreamingDataFrame.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.sliding_count_window"></a>

#### StreamingDataFrame.sliding\_count\_window

```python
def sliding_count_window(
        count: int,
        name: Optional[str] = None) -> SlidingCountWindowDefinition
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1518)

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

**Arguments**:

- `count`: The length of each window. The number of messages to include in the window.
- `name`: The unique identifier for the window. If not provided, it will be
automatically generated based on the window's properties.

**Returns**:

`SlidingCountWindowDefinition` instance representing the sliding window
configuration.
This object can be further configured with aggregation functions
like `sum`, `count`, etc. applied to the StreamingDataFrame.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.session_window"></a>

#### StreamingDataFrame.session\_window

```python
def session_window(
        inactivity_gap_ms: Union[int, timedelta],
        grace_ms: Union[int, timedelta] = 0,
        name: Optional[str] = None,
        on_late: Optional[WindowOnLateCallback] = None
) -> SessionWindowDefinition
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1571)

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

**Arguments**:

- `inactivity_gap_ms`: The maximum gap between two consecutive events of
the same session. If no new event arrives within this interval of an
existing session's boundary, the session closes.
Can be specified as either an `int` representing milliseconds
or a `timedelta` object.
>***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
value.
- `grace_ms`: Delays closing by this amount, giving late events extra time
to arrive. An event is late only when its timestamp falls below
`watermark - inactivity_gap - grace`. With the default of `0` there is
still a full inactivity gap of out-of-order tolerance.
Can be specified as either an `int` representing milliseconds
or a `timedelta` object.
>***NOTE:*** `timedelta` objects will be rounded to the closest millisecond
value.
- `name`: The unique identifier for the window. If not provided, it will be
automatically generated based on the window's properties.
- `on_late`: an optional callback to react on late records in sessions and
to configure the logging of such events.
If the callback returns `True`, the message about a late record will be logged
(default behavior).
Otherwise, no message will be logged.

**Returns**:

`SessionWindowDefinition` instance representing the session window
configuration.
This object can be further configured with aggregation functions
like `sum`, `count`, etc. applied to the StreamingDataFrame.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.fill"></a>

#### StreamingDataFrame.fill

```python
def fill(*columns: str, **mapping: Any) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1682)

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

**Arguments**:

- `columns`: a list of column names as strings.
- `mapping`: a dictionary where keys are column names and values are the fill values.

**Returns**:

the original `StreamingDataFrame` instance for chaining.

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.drop"></a>

#### StreamingDataFrame.drop

```python
def drop(columns: Union[str, List[str]],
         errors: Literal["ignore", "raise"] = "raise") -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1734)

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

**Arguments**:

- `columns`: a single column name or a list of names, where names are `str`
- `errors`: If "ignore", suppress error and only existing labels are dropped.
Default - `"raise"`.

**Returns**:

a new StreamingDataFrame instance

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.sink"></a>

#### StreamingDataFrame.sink

```python
def sink(sink: BaseSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1778)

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

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.concat"></a>

#### StreamingDataFrame.concat

```python
def concat(other: "StreamingDataFrame") -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1816)

Concatenate two StreamingDataFrames together and return a new one.

The transformations applied on this new StreamingDataFrame will update data
from both origins.

Use it to concatenate dataframes belonging to different topics as well as to merge the branches
of the same original dataframe.

If concatenated dataframes belong to different topics, the stateful operations
on the new dataframe will create different state stores
unrelated to the original dataframes and topics.
The same is true for the repartition topics created by `.group_by()`.

**Arguments**:

- `other`: other StreamingDataFrame

**Returns**:

a new StreamingDataFrame

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.join_asof"></a>

#### StreamingDataFrame.join\_asof

```python
def join_asof(right: "StreamingDataFrame",
              how: AsOfJoinHow = "inner",
              on_merge: Union[OnOverlap, Callable[[Any, Any], Any]] = "raise",
              grace_ms: Union[int, timedelta] = timedelta(days=7),
              name: Optional[str] = None) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1852)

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

**Arguments**:

- `right`: a StreamingDataFrame to join with.
- `how`: the join strategy. Can be one of:
- "inner" - emit the output for the left record only when the match is found (default)
- "left" - emit the result for each left record even without matches on the right side
Default - `"inner"`.
- `on_merge`: how to merge the matched records together assuming they are dictionaries:
- "raise" - fail with an error if the same keys are found in both dictionaries
- "keep-left" - prefer the keys from the left record.
- "keep-right" - prefer the keys from the right record
- callback - a callback in form "(<left>, <right>) -> <new record>" to merge the records manually.
  Use it to customize the merging logic or when one of the records is not a dictionary.
  WARNING: Custom merge functions must not mutate the input values as this will lead to
  inconsistencies in the state store. Always return a new object instead.
- `grace_ms`: how long to keep the right records in the store in event time.
(the time is taken from the records' timestamps).
It can be specified as either an `int` representing milliseconds or as a `timedelta` object.
The records are expired per key when the new record gets added.
Default - 7 days.
- `name`: The unique identifier of the underlying state store for the "right" dataframe.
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

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.join_interval"></a>

#### StreamingDataFrame.join\_interval

```python
def join_interval(
        right: "StreamingDataFrame",
        how: IntervalJoinHow = "inner",
        on_merge: Union[OnOverlap, Callable[[Any, Any], Any]] = "raise",
        grace_ms: Union[int, timedelta] = timedelta(days=7),
        name: Optional[str] = None,
        backward_ms: Union[int, timedelta] = 0,
        forward_ms: Union[int, timedelta] = 0) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L1928)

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

**Arguments**:

- `right`: a StreamingDataFrame to join with.
- `how`: the join strategy. Can be one of:
- "inner" - emit the output for the left record only when the match is found (default)
- "left" - emit the result for each left record even without matches on the right side
- "right" - emit the result for each right record even without matches on the left side
- "outer" - emit the output for both left and right records even without matches
Default - `"inner"`.
- `on_merge`: how to merge the matched records together assuming they are dictionaries:
- "raise" - fail with an error if the same keys are found in both dictionaries
- "keep-left" - prefer the keys from the left record
- "keep-right" - prefer the keys from the right record
- callback - a callback in form "(<left>, <right>) -> <new record>" to merge the records manually.
  Use it to customize the merging logic or when one of the records is not a dictionary.
  WARNING: Custom merge functions must not mutate the input values as this will lead to
  unexpected exceptions or incorrect data in the joined stream. Always return a new object instead.
- `grace_ms`: how long to keep records in the store in event time.
(the time is taken from the records' timestamps).
It can be specified as either an `int` representing milliseconds or as a `timedelta` object.
The records are expired per key when the new record gets added.
Default - 7 days.
- `name`: The unique identifier of the underlying state store.
If not provided, it will be generated based on the underlying topic names.
Provide a custom name if you need to join the same right dataframe multiple times
within the application.
- `backward_ms`: How far back in time to look for matches from the right side.
Can be specified as either an `int` representing milliseconds or as a `timedelta` object.
Must not be greater than `grace_ms`. Default - 0.
- `forward_ms`: How far forward in time to look for matches from the right side.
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

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.join_lookup"></a>

#### StreamingDataFrame.join\_lookup

```python
def join_lookup(lookup: BaseLookup,
                fields: dict[str, BaseField],
                on: Optional[Union[str, Callable[[dict[str, Any], Any],
                                                 str]]] = None,
                buffer: Optional[LookupBuffer] = None) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L2033)

Note: This is an experimental feature, and its API is likely to change in the future.

Enrich the records in this StreamingDataFrame by performing a lookup join using a custom lookup strategy.

This method allows you to enrich each record in the dataframe with additional data fetched from an external
source, using a user-defined lookup strategy (subclass of BaseLookup) and a set of fields
(subclasses of BaseField) that specify how to extract or map the enrichment data.

Each record's value dictionary is updated in place with the enrichment data.

Lookup implementation part of the standard quixstreams library:
    - `quixstreams.dataframe.joins.lookups.QuixConfigurationService`

**Arguments**:

- `lookup`: An instance of a subclass of BaseLookup that implements the enrichment logic.
- `fields`: A mapping of field names to the lookup Field objects specifying how to extract or map enrichment data.
- `on`: Specifies how to determine the target key for the lookup:
- If a string, it is interpreted as the column name in the value dict to use as the lookup key.
- If a callable, it should accept (value, key) and return the target key as a string.
- If None (default), the message key is used as the lookup key.
- `buffer`: A `LookupBuffer` holding records whose lookup does not resolve
yet, instead of enriching them with field defaults. Requires a state store
and a periodic task, both registered here. If None (default), an unresolved
record goes downstream immediately with its fields' defaults.

**Returns**:

The same StreamingDataFrame instance, with the lookup join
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

<a id="quixstreams.dataframe.dataframe.StreamingDataFrame.register_store"></a>

#### StreamingDataFrame.register\_store

```python
def register_store(store_type: Optional[StoreTypes] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/dataframe.py#L2138)

Register the default store for the current stream_id in StateStoreManager.

**Arguments**:

- `store_type`: optional store implementation override.

<a id="quixstreams.dataframe.series"></a>

## quixstreams.dataframe.series

<a id="quixstreams.dataframe.series.StreamingSeries"></a>

### StreamingSeries

```python
class StreamingSeries()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L59)

`StreamingSeries` are typically generated by `StreamingDataframes` when getting
elements from, or performing certain operations on, a `StreamingDataframe`,
thus acting as a representation of "column" value.

They share some operations with the `StreamingDataframe`, but also provide some
additional functionality.

Most column value operations are handled by this class, and `StreamingSeries` can
generate other `StreamingSeries` as a result of said operations.


What it Does:

- Allows ways to do simple operations with dataframe "column"/dictionary values:
    - Basic ops like add, subtract, modulo, etc.
- Enables comparisons/inequalities:
    - Greater than, equals, etc.
    - and/or, is/not operations
- Can check for existence of columns in `StreamingDataFrames`
- Enables chaining of various operations together


How to Use:

For the most part, you may not even notice this class exists!
They will naturally be created as a result of typical `StreamingDataFrame` use.

Auto-complete should help you with valid methods and type-checking should alert
you to invalid operations between `StreamingSeries`.

In general, any typical Pands dataframe operation between columns should be valid
with `StreamingSeries`, and you shouldn't have to think about them explicitly.


Example Snippet:

```python
# Random methods for example purposes. More detailed explanations found under
# various methods or in the docs folder.

sdf = StreamingDataFrame()
sdf = sdf["column_a"].apply(a_func).apply(diff_func, stateful=True)
sdf["my_new_bool_field"] = sdf["column_b"].contains("this_string")
sdf["new_sum_field"] = sdf["column_c"] + sdf["column_d"] + 2
sdf = sdf[["column_a"] & (sdf["new_sum_field"] >= 10)]
```

<a id="quixstreams.dataframe.series.StreamingSeries.from_apply_callback"></a>

#### StreamingSeries.from\_apply\_callback

```python
@classmethod
def from_apply_callback(cls, func: ApplyWithMetadataCallback,
                        sdf_id: int) -> "StreamingSeries"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L125)

Create a StreamingSeries from a function.

The provided function will be wrapped into `Apply`

**Arguments**:

- `func`: a function to apply
- `sdf_id`: the id of the calling `SDF`.

**Returns**:

instance of `StreamingSeries`

<a id="quixstreams.dataframe.series.StreamingSeries.apply"></a>

#### StreamingSeries.apply

```python
def apply(func: ApplyCallback) -> "StreamingSeries"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L152)

Add a callable to the execution list for this series.

The provided callable should accept a single argument, which will be its input.
The provided callable should similarly return one output, or None

They can be chained together or included with other operations.


Example Snippet:

```python
# The `StreamingSeries` are generated when `sdf["COLUMN_NAME"]` is called.
# This stores a string in state and capitalizes the column value; the result is
# assigned to a new column.
#  Another apply converts a str column to an int, assigning it to a new column.

def func(value: str, state: State):
    if value != state.get("my_store_key"):
        state.set("my_store_key") = value
    return v.upper()

sdf = StreamingDataFrame()
sdf["new_col"] = sdf["a_column"]["nested_dict_key"].apply(func, stateful=True)
sdf["new_col_2"] = sdf["str_col"].apply(lambda v: int(v)) + sdf["str_col2"] + 2
```

**Arguments**:

- `func`: a callable with one argument and one output

**Returns**:

a new `StreamingSeries` with the new callable added

<a id="quixstreams.dataframe.series.StreamingSeries.compose_returning"></a>

#### StreamingSeries.compose\_returning

```python
def compose_returning() -> ReturningExecutor
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L186)

Compose a list of functions from this StreamingSeries and its parents into one

big closure that always returns the transformed record.

This closure is to be used to execute the functions in the stream and to get
the result of the transformations.

Stream may only contain simple "apply" functions to be able to compose itself
into a returning function.

**Returns**:

a callable accepting value, key and timestamp and
returning a tuple "(value, key, timestamp)

<a id="quixstreams.dataframe.series.StreamingSeries.test"></a>

#### StreamingSeries.test

```python
def test(value: Any,
         key: Any,
         timestamp: int,
         headers: Optional[Any] = None,
         ctx: Optional[MessageContext] = None) -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L201)

A shorthand to test `StreamingSeries` with provided value

and `MessageContext`.

**Arguments**:

- `value`: value to pass through `StreamingSeries`
- `ctx`: instance of `MessageContext`, optional.
Provide it if the StreamingSeries instance has
functions calling `get_current_key()`.
Default - `None`.

**Returns**:

result of `StreamingSeries`

<a id="quixstreams.dataframe.series.StreamingSeries.isin"></a>

#### StreamingSeries.isin

```python
def isin(other: Container) -> "StreamingSeries"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L266)

Check if series value is in "other".

Same as "StreamingSeries in other".

Runtime result will be a `bool`.


Example Snippet:

```python
from quixstreams import Application

# Check if "str_column" is contained in a column with a list of strings and
# assign the resulting `bool` to a new column: "has_my_str".

sdf = app.dataframe()
sdf["has_my_str"] = sdf["str_column"].isin(sdf["column_with_list_of_strs"])
```

**Arguments**:

- `other`: a container to check

**Returns**:

new StreamingSeries

<a id="quixstreams.dataframe.series.StreamingSeries.contains"></a>

#### StreamingSeries.contains

```python
def contains(other: Union["StreamingSeries", object]) -> "StreamingSeries"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L297)

Check if series value contains "other"

Same as "other in StreamingSeries".

Runtime result will be a `bool`.


Example Snippet:

```python
from quixstreams import Application

# Check if "column_a" contains "my_substring" and assign the resulting
# `bool` to a new column: "has_my_substr"

sdf = app.dataframe()
sdf["has_my_substr"] = sdf["column_a"].contains("my_substring")
```

**Arguments**:

- `other`: object to check

**Returns**:

new StreamingSeries

<a id="quixstreams.dataframe.series.StreamingSeries.is_"></a>

#### StreamingSeries.is\_

```python
def is_(other: Union["StreamingSeries", object]) -> "StreamingSeries"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L322)

Check if series value refers to the same object as `other`

Runtime result will be a `bool`.


Example Snippet:

```python
# Check if "column_a" is the same as "column_b" and assign the resulting `bool`
#  to a new column: "is_same"

from quixstreams import Application
sdf = app.dataframe()
sdf["is_same"] = sdf["column_a"].is_(sdf["column_b"])
```

**Arguments**:

- `other`: object to check for "is"

**Returns**:

new StreamingSeries

<a id="quixstreams.dataframe.series.StreamingSeries.isnot"></a>

#### StreamingSeries.isnot

```python
def isnot(other: Union["StreamingSeries", object]) -> "StreamingSeries"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L345)

Check if series value does not refer to the same object as `other`

Runtime result will be a `bool`.


Example Snippet:

```python
from quixstreams import Application

# Check if "column_a" is the same as "column_b" and assign the resulting `bool`
# to a new column: "is_not_same"

sdf = app.dataframe()
sdf["is_not_same"] = sdf["column_a"].isnot(sdf["column_b"])
```

**Arguments**:

- `other`: object to check for "is_not"

**Returns**:

new StreamingSeries

<a id="quixstreams.dataframe.series.StreamingSeries.isnull"></a>

#### StreamingSeries.isnull

```python
def isnull() -> "StreamingSeries"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L369)

Check if series value is None.

Runtime result will be a `bool`.


Example Snippet:

```python
from quixstreams import Application

# Check if "column_a" is null and assign the resulting `bool` to a new column:
# "is_null"

sdf = app.dataframe()
sdf["is_null"] = sdf["column_a"].isnull()
```

**Returns**:

new StreamingSeries

<a id="quixstreams.dataframe.series.StreamingSeries.notnull"></a>

#### StreamingSeries.notnull

```python
def notnull() -> "StreamingSeries"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L392)

Check if series value is not None.

Runtime result will be a `bool`.


Example Snippet:

```python
from quixstreams import Application

# Check if "column_a" is not null and assign the resulting `bool` to a new column:
# "is_not_null"

sdf = app.dataframe()
sdf["is_not_null"] = sdf["column_a"].notnull()
```

**Returns**:

new StreamingSeries

<a id="quixstreams.dataframe.series.StreamingSeries.abs"></a>

#### StreamingSeries.abs

```python
def abs() -> "StreamingSeries"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/series.py#L415)

Get absolute value of the series value.

Example Snippet:

```python
from quixstreams import Application

# Get absolute value of "int_col" and add it to "other_int_col".
# Finally, assign the result to a new column: "abs_col_sum".

sdf = app.dataframe()
sdf["abs_col_sum"] = sdf["int_col"].abs() + sdf["other_int_col"]
```

**Returns**:

new StreamingSeries

<a id="quixstreams.dataframe"></a>

## quixstreams.dataframe

<a id="quixstreams.dataframe.utils"></a>

## quixstreams.dataframe.utils

<a id="quixstreams.dataframe.utils.ensure_milliseconds"></a>

#### ensure\_milliseconds

```python
def ensure_milliseconds(delta: Union[int, timedelta]) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/utils.py#L5)

Convert timedelta to milliseconds.

If the `delta` is not
This function will also round the value to the closest milliseconds in case of
higher precision.

**Arguments**:

- `delta`: `timedelta` object

**Returns**:

timedelta value in milliseconds as `int`

<a id="quixstreams.dataframe.joins.lookups.buffer_sweep"></a>

## quixstreams.dataframe.joins.lookups.buffer\_sweep

The settlement pass shared by the record path and the deadline tick: find the
keys whose earliest withheld record has run out of grace, and settle them per
`on_timeout`.

The record path runs it with tight budgets on every record; the tick runs it in
a loop with wider ones. Neither re-runs the lookup - a record that reaches its
deadline is settled, not retried.

<a id="quixstreams.dataframe.joins.lookups.buffer_sweep.SweepResult"></a>

### SweepResult

```python
class SweepResult(NamedTuple)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_sweep.py#L43)

What one sweep emitted, and how many keys it got through.

<a id="quixstreams.dataframe.joins.lookups.buffer_sweep.BufferSweeper"></a>

### BufferSweeper

```python
class BufferSweeper()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_sweep.py#L50)

Settles keys whose withheld records have run out of grace.

<a id="quixstreams.dataframe.joins.lookups.buffer_sweep.BufferSweeper.sweep"></a>

#### BufferSweeper.sweep

```python
def sweep(transaction: TimestampedPartitionTransaction,
          index: PendingIndex,
          cutoff: int,
          skip: Optional[bytes],
          prefix_budget: int = SWEEP_BUDGET) -> SweepResult
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_sweep.py#L62)

Settle the keys that are due, up to the budgets.

**Arguments**:

- `transaction`: The store transaction of the partition being swept.
- `index`: The pending index, on that same transaction.
- `cutoff`: Arrival time at or below which a record has timed out.
- `skip`: A prefix the caller settles itself, or `None`.
- `prefix_budget`: Cap on keys settled in this call.

**Returns**:

The emissions and the number of keys settled.

<a id="quixstreams.dataframe.joins.lookups.postgresql"></a>

## quixstreams.dataframe.joins.lookups.postgresql

<a id="quixstreams.dataframe.joins.lookups.postgresql.BasePostgresLookupField"></a>

### BasePostgresLookupField

```python
@dataclasses.dataclass(frozen=True)
class BasePostgresLookupField(BaseField, abc.ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L31)

<a id="quixstreams.dataframe.joins.lookups.postgresql.BasePostgresLookupField.build_query"></a>

#### BasePostgresLookupField.build\_query

```python
@abc.abstractmethod
def build_query(
    on: str, value: dict[str, Any]
) -> Tuple[sql.Composable, Union[dict[str, Any], Tuple[str, ...]]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L38)

Build the SQL query string for this field.

**Arguments**:

- `on`: The key to use in the WHERE clause for lookup.
- `value`: The message value, used to substitute parameters in the query.

**Returns**:

A tuple of the SQL query string and the parameters.

<a id="quixstreams.dataframe.joins.lookups.postgresql.BasePostgresLookupField.result"></a>

#### BasePostgresLookupField.result

```python
@abc.abstractmethod
def result(cursor: pg_cursor) -> Union[dict[str, Any], list[dict[str, Any]]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L52)

Extract the result from the cursor based on the field definition.

**Arguments**:

- `cursor`: The Postgres cursor containing the query results.

**Returns**:

The extracted data, either a single row or a list of rows.

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookupField"></a>

### PostgresLookupField

```python
@dataclasses.dataclass(frozen=True)
class PostgresLookupField(BasePostgresLookupField)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L64)

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookupField.build_query"></a>

#### PostgresLookupField.build\_query

```python
def build_query(on: str,
                value: dict[str, Any]) -> Tuple[sql.Composed, Tuple[str, ...]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L103)

Build the SQL query string for this field.

**Arguments**:

- `on`: The key to use in the WHERE clause for lookup.
- `value`: The message value, used to substitute parameters in the query.

**Returns**:

A tuple of the SQL query string and the parameters.

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookupField.result"></a>

#### PostgresLookupField.result

```python
def result(cursor: pg_cursor) -> Union[dict[str, Any], list[dict[str, Any]]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L133)

Extract the result from the cursor based on the field definition.

**Arguments**:

- `cursor`: The SQLite cursor containing the query results.

**Returns**:

The extracted data, either a single row or a list of rows.

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookupQueryField"></a>

### PostgresLookupQueryField

```python
@dataclasses.dataclass(frozen=True)
class PostgresLookupQueryField(BasePostgresLookupField)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L148)

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookupQueryField.result"></a>

#### PostgresLookupQueryField.result

```python
def result(cursor: pg_cursor) -> Union[list[Any], Any]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L161)

Extract the result from the cursor based on the field definition.

**Arguments**:

- `cursor`: The Postgres cursor containing the query results.

**Returns**:

The extracted data, either a single row or a list of rows.

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookup"></a>

### PostgresLookup

```python
class PostgresLookup(BaseLookup[Union[PostgresLookupField,
                                      PostgresLookupQueryField]])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L174)

Lookup join implementation for enriching streaming data with data from a Postgres database.

This class queries a Postgres database for each field, using a persistent connection and per-field caching
based on a configurable TTL. The cache is a "Least Recently Used" (LRU) cache with a configurable maximum size.

**Example**:

  
  This is a join on kafka record column `k_colX` with table column `t_col2`
  (where their values are equal).
  
```python
    lookup = PostgresLookup(**credentials)
    fields = {"my_field": lookup.field(table="my_table", columns=["t_col2"], on="t_col1")}
    sdf = sdf.join_lookup(lookup, fields, on="k_colX")
```
  Note that `join_lookup` uses `on=<kafka message key>` if a column is not provided.

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookup.__init__"></a>

#### PostgresLookup.\_\_init\_\_

```python
def __init__(host: str,
             port: int,
             dbname: str,
             user: str,
             password: str,
             connection_timeout_seconds: int = 30,
             statement_timeout_seconds: int = 30,
             cache_size: int = 1000,
             **kwargs)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L194)

**Arguments**:

- `host`: PostgreSQL server address.
- `port`: PostgreSQL server port.
- `dbname`: PostgreSQL database name.
- `user`: Database username.
- `password`: Database user password.
- `connection_timeout_seconds`: Timeout for connection.
- `statement_timeout_seconds`: Timeout for DDL operations such as table
creation or schema updates.
- `cache_size`: Maximum number of fields to keep in the LRU cache. Default is 1000.
- `kwargs`: Additional parameters for `psycopg2.connect`.

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookup.field"></a>

#### PostgresLookup.field

```python
def field(table: str,
          columns: list[str],
          on: str,
          order_by: str = "",
          order_by_direction: Literal["ASC", "DESC"] = "ASC",
          schema: str = "public",
          ttl: float = 60.0,
          default: Any = None,
          first_match_only: bool = True) -> PostgresLookupField
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L318)

Field definition for use with PostgresLookup in lookup joins.

Table and column names are sanitized to prevent SQL injection.
Rows will be deserialized into a dictionary with column names as keys.

Example:
With kafka records formatted as:
row = {"k_colX": "value_a", "k_colY": "value_b"}

We want to join this to DB table record(s) where table column `t_col2` has the
same value as kafka row's key `k_colX` (`value_a`).

```python
    lookup = PostgresLookup(**credentials)

    # Select the value in `db_col1` from the table `my_table` where `col2` matches the `sdf.join_lookup` on parameter.
    fields = {"my_field": lookup.field(table="my_table", columns=["t_col1", "t_col2"], on="t_col2")}

    # After the lookup the `my_field` column in the message contains:
    # {"t_col1": <row1 t_col1 value>, "t_col2": <row1 t_col2 value>}
    sdf = sdf.join_lookup(lookup, fields, on="kafka_col1")
```

```python
    lookup = PostgresLookup(**credentials)

    # Select the value in `t_col1` from the table `my_table` where `t_col2` matches the `sdf.join_lookup` on parameter.
    fields = {"my_field": lookup.field(table="my_table", columns=["t_col1", "t_col2"], on="t_col2", first_match_only=False)}

    # After the lookup the `my_field` column in the message contains:
    # [
    #   {"t_col1": <row1 t_col1 value>, "t_col2": <row1 t_col2 value>},
    #   {"t_col1": <row2 t_col1 value>, "t_col2": <row2 t_col2 value>},
    #   ...
    #   {"t_col1": <rowN col1 value>, "t_col2": <rowN t_col2 value>,},
    # ]
    sdf = sdf.join_lookup(lookup, fields, on="k_colX")
```

**Arguments**:

- `table`: Name of the table to query in the Postgres database.
- `columns`: List of columns to select from the table.
- `on`: The column name to use in the WHERE clause for matching against the target key.
- `order_by`: Optional ORDER BY clause to sort the results.
- `order_by_direction`: Direction of the ORDER BY clause, either "ASC" or "DESC". Default is "ASC".
- `schema`: the table schema; if unsure leave as default ("public").
- `ttl`: Time-to-live for cache in seconds. Default is 60.0.
- `default`: Default value if no result is found. Default is None.
- `first_match_only`: If True, only the first row is returned; otherwise, all rows are returned.

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookup.query_field"></a>

#### PostgresLookup.query\_field

```python
def query_field(query: str,
                ttl: float = 60.0,
                default: Any = None,
                first_match_only: bool = True) -> PostgresLookupQueryField
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L392)

Field definition for use with PostgresLookup in lookup joins.

Enables advanced SQL queries with support for parameter substitution from message columns, allowing dynamic lookups.

The `sdf.join_lookup` `on` parameter is not used in the query itself, but is important for cache management. When caching is enabled, the query is executed once per TTL for each unique target key.

Query results are returned as tuples of values, without additional deserialization.

Example:

```python
    lookup = PostgresLookup(**credentials)

    # Select all columns from the first row of `my_table` where `col2` matches the value of `field1` in the message.
    fields = {"my_field": lookup.query_field("SELECT * FROM my_table WHERE col2 = %(field_1)s")}

    # After the lookup, the `my_field` column in the message will contain:
    # [<row1 col1 value>, <row1 col2 value>, ..., <row1 colN value>]
    sdf = sdf.join_lookup(lookup, fields)
```

```python
    lookup = PostgresLookup(**creds)

    # Select all columns from all rows of `my_table` where `col2` matches the value of `field1` in the message.
    fields = {"my_field": lookup.query_field("SELECT * FROM my_table WHERE col2 = %(field_1)s", first_match_only=False)}

    # After the lookup, the `my_field` column in the message will contain:
    # [
    #   [<row1 col1 value>, <row1 col2 value>, ..., <row1 colN value>],
    #   [<row2 col1 value>, <row2 col2 value>, ..., <row2 colN value>],
    #   ...
    #   [<rowN col1 value>, <rowN col2 value>, ..., <rowN colN value>],
    # ]
    sdf = sdf.join_lookup(lookup, fields)
```

**Arguments**:

- `query`: SQL query to execute.
- `ttl`: Time-to-live for cache in seconds. Default is 60.0.
- `default`: Default value if no result is found. Default is None.
- `first_match_only`: If True, only the first row is returned; otherwise, all rows are returned.

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookup.join"></a>

#### PostgresLookup.join

```python
def join(fields: Mapping[str, Union[PostgresLookupField,
                                    PostgresLookupQueryField]], on: str,
         value: dict[str,
                     Any], key: Any, timestamp: int, headers: Any) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L446)

Enrich the message value in-place by querying SQLite for each field and caching results per TTL.

**Arguments**:

- `fields`: Mapping of field names to BaseSQLiteLookupField objects specifying how to extract and map enrichment data.
- `on`: The key used in the WHERE clause for SQLiteLookupField lookup.
- `value`: The message value.
- `key`: The message key.
- `timestamp`: The message timestamp.
- `headers`: The message headers.

**Returns**:

None. The input value dictionary is updated in-place with the enriched data.

<a id="quixstreams.dataframe.joins.lookups.postgresql.PostgresLookup.cache_info"></a>

#### PostgresLookup.cache\_info

```python
def cache_info() -> CacheInfo
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/postgresql.py#L486)

Get cache statistics for the SQLiteLookup LRU cache.

**Returns**:

A dictionary containing cache statistics: hits, misses, size, maxsize.

<a id="quixstreams.dataframe.joins.lookups.buffer_node"></a>

## quixstreams.dataframe.joins.lookups.buffer\_node

<a id="quixstreams.dataframe.joins.lookups.buffer_node.BufferTransformFunction"></a>

### BufferTransformFunction

```python
class BufferTransformFunction(TransformFunction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_node.py#L17)

The stream node wrapping a `BufferOperator`.

<a id="quixstreams.dataframe.joins.lookups.buffer_node.BufferTransformFunction.get_executor"></a>

#### BufferTransformFunction.get\_executor

```python
def get_executor(*child_executors: VoidExecutor) -> VoidExecutor
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_node.py#L24)

**Arguments**:

- `child_executors`: The executors of everything after this node.

**Returns**:

The executor to install, which also binds the deadline tick's
downstream for the lifetime of the composed dataframe.

<a id="quixstreams.dataframe.joins.lookups.buffer_release"></a>

## quixstreams.dataframe.joins.lookups.buffer\_release

Bookkeeping for one release: which of a key's withheld records leave, and what
that costs the store.

`delete_interval` addresses a millisecond, not a record, so a millisecond
holding several arrivals is all-or-nothing. A release that frees some of them
and keeps others therefore deletes the whole millisecond and writes the kept
ones back, which is why `ReleasePlan` needs a snapshot of a retained record
taken before the lookup ran on it again.

<a id="quixstreams.dataframe.joins.lookups.buffer_release.log_release"></a>

#### log\_release

```python
def log_release(*, key: Any, emitted: int, retained: int,
                elapsed_ms: float) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_release.py#L35)

Report the size and cost of one release.

**Arguments**:

- `key`: The message key released.
- `emitted`: Records sent downstream.
- `retained`: Records still inside their grace window.
- `elapsed_ms`: Wall-clock time the release took.

<a id="quixstreams.dataframe.joins.lookups.buffer_release.Withheld"></a>

### Withheld

```python
class Withheld(NamedTuple)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_release.py#L69)

A record staying in the buffer, with the envelope to rewrite it from.

<a id="quixstreams.dataframe.joins.lookups.buffer_release.crowded_milliseconds"></a>

#### crowded\_milliseconds

```python
def crowded_milliseconds(survivors: list[Any]) -> set[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_release.py#L76)

**Arguments**:

- `survivors`: The envelopes a release is about to examine.

**Returns**:

The arrival milliseconds holding more than one of them.

<a id="quixstreams.dataframe.joins.lookups.buffer_release.snapshot_for_rewrite"></a>

#### snapshot\_for\_rewrite

```python
def snapshot_for_rewrite(envelope: Any, crowded: set[int]) -> Optional[Any]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_release.py#L85)

Copy an envelope that may have to be written back after its millisecond is

deleted. Taken before the lookup runs, which mutates the value in place.

**Arguments**:

- `envelope`: The envelope about to be examined.
- `crowded`: The milliseconds from `crowded_milliseconds()`.

**Returns**:

A deep copy, or `None` if this record's millisecond is its own.

<a id="quixstreams.dataframe.joins.lookups.buffer_release.ReleasePlan"></a>

### ReleasePlan

```python
class ReleasePlan()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_release.py#L99)

What one release frees and what it keeps, as store operations.

<a id="quixstreams.dataframe.joins.lookups.buffer_release.ReleasePlan.release"></a>

#### ReleasePlan.release

```python
def release(receive_ms: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_release.py#L115)

Record that the arrival at `receive_ms` is leaving the buffer.

**Arguments**:

- `receive_ms`: The record's arrival time.

<a id="quixstreams.dataframe.joins.lookups.buffer_release.ReleasePlan.keep"></a>

#### ReleasePlan.keep

```python
def keep(withheld: Withheld) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_release.py#L124)

Record that an arrival stays. Must be called in arrival order.

**Arguments**:

- `withheld`: The record and the envelope to rewrite it from.

<a id="quixstreams.dataframe.joins.lookups.buffer_release.ReleasePlan.apply"></a>

#### ReleasePlan.apply

```python
def apply(transaction: TimestampedPartitionTransaction, prefix: bytes) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_release.py#L139)

Delete the released records and write back their crowded neighbours.

**Arguments**:

- `transaction`: The store transaction of the record's partition.
- `prefix`: The store prefix of the key being released.

<a id="quixstreams.dataframe.joins.lookups.buffer_bookkeeping"></a>

## quixstreams.dataframe.joins.lookups.buffer\_bookkeeping

Rate-limited warnings for the lookup buffer.

<a id="quixstreams.dataframe.joins.lookups.buffer_bookkeeping.BufferBookkeeping"></a>

### BufferBookkeeping

```python
class BufferBookkeeping()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_bookkeeping.py#L19)

Rate-limits what the buffer logs.

<a id="quixstreams.dataframe.joins.lookups.buffer_operator"></a>

## quixstreams.dataframe.joins.lookups.buffer\_operator

The record path of the lookup buffer: everything that happens while a record is
passing through `join_lookup(..., buffer=...)`.

The same work driven by the clock instead of by a record lives in
`buffer_tick.py`, and the part both share in `buffer_sweep.py`.

<a id="quixstreams.dataframe.joins.lookups.buffer_operator.BufferOperator"></a>

### BufferOperator

```python
class BufferOperator()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_operator.py#L47)

The callable `join_lookup()` installs on the record path.

<a id="quixstreams.dataframe.joins.lookups.buffer_operator.BufferOperator.bind_downstream"></a>

#### BufferOperator.bind\_downstream

```python
def bind_downstream(downstream: VoidExecutor) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_operator.py#L85)

Give the deadline tick the executor to emit through.

**Arguments**:

- `downstream`: The composed executor of everything after this node.

<a id="quixstreams.dataframe.joins.lookups.buffer_operator.BufferOperator.tick"></a>

#### BufferOperator.tick

```python
def tick() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_operator.py#L93)

Settle whatever is due on the clock. Registered as a periodic task.

<a id="quixstreams.dataframe.joins.lookups.buffer_state"></a>

## quixstreams.dataframe.joins.lookups.buffer\_state

The durable index of which message-key prefixes currently hold withheld records.

Two namespaces inside the buffer's store, both written only by
`PendingIndex.flush()`:

- `INDEX_PREFIX`: one marker per prefix,
  `[earliest_receive_ms, key_kind, count]`, where `count` is the records the
  prefix holds.
- `QUEUE_PREFIX`: the same prefixes keyed by that arrival time, so the sweep
  finds what is due with a range read instead of a scan.

The recorded arrival time is a lower bound. Too low costs a wasted range read;
too high would hide withheld records from the sweep for good.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.prefix_for_key"></a>

#### prefix\_for\_key

```python
def prefix_for_key(key: Any) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L78)

Map a message key to the store prefix its records are held under.

`LookupBuffer.validate_key_deserializers()` turns the `ValueError` below into
a build-time failure for the topic-wide case.

**Arguments**:

- `key`: The message key.

**Raises**:

- `ValueError`: if the key is not `bytes`, `str` or `None`, or if it
encodes to one of the index's own namespaces.

**Returns**:

The escaped store prefix.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex"></a>

### PendingIndex

```python
class PendingIndex()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L150)

One store transaction's view of the pending index.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.get"></a>

#### PendingIndex.get

```python
def get(prefix: bytes) -> Optional[list]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L160)

**Arguments**:

- `prefix`: The store prefix.

**Returns**:

`[earliest_receive_ms, key_kind, count]`, or `None` if the
prefix holds nothing.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.entry"></a>

#### PendingIndex.entry

```python
def entry(encoded: str) -> Optional[list]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L168)

`get()` for a prefix already in its base64 form.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.due"></a>

#### PendingIndex.due

```python
def due(cutoff: int, limit: int) -> list[list]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L176)

**Arguments**:

- `cutoff`: Arrival time at or below which a prefix is due.
- `limit`: Cap on entries read.

**Returns**:

`[encoded_prefix, queued_receive_ms]` pairs, earliest first.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.earliest"></a>

#### PendingIndex.earliest

```python
def earliest() -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L188)

**Returns**:

The earliest queued arrival time in the partition, if any.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.count"></a>

#### PendingIndex.count

```python
def count(prefix: bytes) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L214)

**Returns**:

Records the prefix holds. Zero if there is no marker.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.set_count"></a>

#### PendingIndex.set\_count

```python
def set_count(prefix: bytes, count: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L219)

Record how many records a prefix holds. No-op if there is no marker.

**Arguments**:

- `prefix`: The store prefix.
- `count`: Records the prefix now holds.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.decrement"></a>

#### PendingIndex.decrement

```python
def decrement(prefix: bytes, removed: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L232)

**Arguments**:

- `removed`: Records that left the store. Clamped at zero.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.set_earliest"></a>

#### PendingIndex.set\_earliest

```python
def set_earliest(prefix: bytes, receive_ms: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L237)

Move an existing marker to a new arrival time. No-op if there is none.

**Arguments**:

- `prefix`: The store prefix.
- `receive_ms`: The prefix's earliest surviving arrival time.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.requeue"></a>

#### PendingIndex.requeue

```python
def requeue(encoded: str, receive_ms: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L256)

Replace a queue entry whose marker no longer claims it.

The entry at `receive_ms` is removed; a surviving marker is rewritten in
the same flush, which queues it again at the arrival time it now claims.

**Arguments**:

- `encoded`: The prefix in its base64 form.
- `receive_ms`: The arrival time the stale entry is queued at.

<a id="quixstreams.dataframe.joins.lookups.buffer_state.PendingIndex.flush"></a>

#### PendingIndex.flush

```python
def flush() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_state.py#L270)

Write back every entry this instance changed.

The only writer of either namespace: the previously persisted queue
entry is deleted before the new one is written, so a prefix is never
queued twice or queued at a deadline its marker no longer claims.
Entries handed to `requeue()` go first, so a prefix repaired and
rewritten in the same callback keeps its new entry.

<a id="quixstreams.dataframe.joins.lookups"></a>

## quixstreams.dataframe.joins.lookups

<a id="quixstreams.dataframe.joins.lookups.buffer_tick"></a>

## quixstreams.dataframe.joins.lookups.buffer\_tick

The clock-driven half of the buffer: settles deadlines on a partition with no
traffic, so `on_timeout` holds with zero input records.

`DataFrameRegistry.run_periodic_tasks()` calls `BufferTicker.tick()` on every
iteration of the Application's run loop, which is also its granularity - a
deadline is observed at most once per `consumer_poll_timeout`.

<a id="quixstreams.dataframe.joins.lookups.buffer_tick.BufferTicker"></a>

### BufferTicker

```python
class BufferTicker()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_tick.py#L42)

Settles buffer deadlines from the Application's run loop.

<a id="quixstreams.dataframe.joins.lookups.buffer_tick.BufferTicker.bind_downstream"></a>

#### BufferTicker.bind\_downstream

```python
def bind_downstream(downstream: VoidExecutor) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_tick.py#L66)

**Arguments**:

- `downstream`: The composed executor emissions are sent through.
Bound once at compose time, so it survives across ticks.

<a id="quixstreams.dataframe.joins.lookups.buffer_tick.BufferTicker.note_deadline"></a>

#### BufferTicker.note\_deadline

```python
def note_deadline(partition: int, deadline_ms: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_tick.py#L73)

Lower a partition's next deadline. The only caller is `_buffer()`, so a

deadline can otherwise only move later, as records leave.

**Arguments**:

- `partition`: The partition the record was withheld on.
- `deadline_ms`: Its arrival time plus `grace_ms`.

<a id="quixstreams.dataframe.joins.lookups.buffer_tick.BufferTicker.tick"></a>

#### BufferTicker.tick

```python
def tick() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_tick.py#L86)

Settle every partition whose earliest deadline has passed.

<a id="quixstreams.dataframe.joins.lookups.sqlite"></a>

## quixstreams.dataframe.joins.lookups.sqlite

<a id="quixstreams.dataframe.joins.lookups.sqlite.BaseSQLiteLookupField"></a>

### BaseSQLiteLookupField

```python
@dataclasses.dataclass(frozen=True)
class BaseSQLiteLookupField(BaseField, abc.ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L22)

<a id="quixstreams.dataframe.joins.lookups.sqlite.BaseSQLiteLookupField.build_query"></a>

#### BaseSQLiteLookupField.build\_query

```python
@abc.abstractmethod
def build_query(
    on: str,
    value: dict[str,
                Any]) -> Tuple[str, Union[dict[str, Any], Tuple[str, ...]]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L29)

Build the SQL query string for this field.

**Arguments**:

- `on`: The key to use in the WHERE clause for lookup.
- `value`: The message value, used to substitute parameters in the query.

**Returns**:

A tuple of the SQL query string and the parameters.

<a id="quixstreams.dataframe.joins.lookups.sqlite.BaseSQLiteLookupField.result"></a>

#### BaseSQLiteLookupField.result

```python
@abc.abstractmethod
def result(cursor: sqlite3.Cursor) -> Union[dict[str, Any], list[Any]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L43)

Extract the result from the cursor based on the field definition.

**Arguments**:

- `cursor`: The SQLite cursor containing the query results.

**Returns**:

The extracted data, either a single row or a list of rows.

<a id="quixstreams.dataframe.joins.lookups.sqlite.SQLiteLookupField"></a>

### SQLiteLookupField

```python
@dataclasses.dataclass(frozen=True)
class SQLiteLookupField(BaseSQLiteLookupField)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L55)

Field definition for use with SQLiteLookup in lookup joins.

Table and column names are sanitized to prevent SQL injection.
Rows will be deserialized into a dictionary with column names as keys.

Example:

```python
    lookup = SQLiteLookup(path="/path/to/db.sqlite")

    # Select the value in `col1` from the table `my_table` where `col2` matches the `sdf.join_lookup` on parameter.
    fields = {"my_field": SQLiteLookupField(table="my_table", columns=["col1", "col2"], on="col2")}

    # After the lookup the `my_field` column in the message will contains:
    # {"col1": <row1 col1 value>, "col2": <row1 col2 value>}
    sdf = sdf.join_lookup(lookup, fields)
```

```python
    lookup = SQLiteLookup(path="/path/to/db.sqlite")

    # Select the value in `col1` from the table `my_table` where `col2` matches the `sdf.join_lookup` on parameter.
    fields = {"my_field": SQLiteLookupField(table="my_table", columns=["col1", "col2"], on="col2", first_match_only=False)}

    # After the lookup the `my_field` column in the message will contains:
    # [
    #   {"col1": <row1 col1 value>, "col2": <row1 col2 value>},
    #   {"col1": <row2 col1 value>, "col2": <row2 col2 value>},
    #   ...
    #   {"col1": <rowN col1 value>, "col2": <rowN col2 value>,},
    # ]
    sdf = sdf.join_lookup(lookup, fields)
```

**Arguments**:

- `table`: Name of the table to query in the SQLite database.
- `columns`: List of columns to select from the table.
- `on`: The column name to use in the WHERE clause for matching against the target key.
- `order_by`: Optional ORDER BY clause to sort the results.
- `order_by_direction`: Direction of the ORDER BY clause, either "ASC" or "DESC". Default is "ASC".
- `ttl`: Time-to-live for cache in seconds. Default is 60.0.
- `default`: Default value if no result is found. Default is None.
- `first_match_only`: If True, only the first row is returned; otherwise, all rows are returned.

<a id="quixstreams.dataframe.joins.lookups.sqlite.SQLiteLookupField.build_query"></a>

#### SQLiteLookupField.build\_query

```python
def build_query(on: str, value: dict[str, Any]) -> Tuple[str, Tuple[str, ...]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L136)

Build the SQL query string for this field.

**Arguments**:

- `on`: The key to use in the WHERE clause for lookup.
- `value`: The message value, used to substitute parameters in the query.

**Returns**:

A tuple of the SQL query string and the parameters.

<a id="quixstreams.dataframe.joins.lookups.sqlite.SQLiteLookupField.result"></a>

#### SQLiteLookupField.result

```python
def result(
        cursor: sqlite3.Cursor) -> Union[dict[str, Any], list[dict[str, Any]]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L158)

Extract the result from the cursor based on the field definition.

**Arguments**:

- `cursor`: The SQLite cursor containing the query results.

**Returns**:

The extracted data, either a single row or a list of rows.

<a id="quixstreams.dataframe.joins.lookups.sqlite.SQLiteLookupQueryField"></a>

### SQLiteLookupQueryField

```python
@dataclasses.dataclass(frozen=True)
class SQLiteLookupQueryField(BaseSQLiteLookupField)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L176)

Field definition for use with SQLiteLookup in lookup joins.

Enables advanced SQL queries with support for parameter substitution from message columns, allowing dynamic lookups.

The `sdf.join_lookup` `on` parameter is not used in the query itself, but is important for cache management. When caching is enabled, the query is executed once per TTL for each unique target key.

Query results are returned as tuples of values, without additional deserialization.

Example:

```python
    lookup = SQLiteLookup(path="/path/to/db.sqlite")

    # Select all columns from the first row of `my_table` where `col2` matches the value of `field1` in the message.
    fields = {"my_field": SQLiteLookupQueryField("SELECT * FROM my_table WHERE col2 = :field1")}

    # After the lookup, the `my_field` column in the message will contain:
    # [<row1 col1 value>, <row1 col2 value>, ..., <row1 colN value>]
    sdf = sdf.join_lookup(lookup, fields)
```

```python
    lookup = SQLiteLookup(path="/path/to/db.sqlite")

    # Select all columns from all rows of `my_table` where `col2` matches the value of `field1` in the message.
    fields = {"my_field": SQLiteLookupQueryField("SELECT * FROM my_table WHERE col2 = :field1", first_match_only=False)}

    # After the lookup, the `my_field` column in the message will contain:
    # [
    #   [<row1 col1 value>, <row1 col2 value>, ..., <row1 colN value>],
    #   [<row2 col1 value>, <row2 col2 value>, ..., <row2 colN value>],
    #   ...
    #   [<rowN col1 value>, <rowN col2 value>, ..., <rowN colN value>],
    # ]
    sdf = sdf.join_lookup(lookup, fields)
```

**Arguments**:

- `query`: SQL query to execute.
- `ttl`: Time-to-live for cache in seconds. Default is 60.0.
- `default`: Default value if no result is found. Default is None.
- `first_match_only`: If True, only the first row is returned; otherwise, all rows are returned.

<a id="quixstreams.dataframe.joins.lookups.sqlite.SQLiteLookupQueryField.result"></a>

#### SQLiteLookupQueryField.result

```python
def result(cursor: sqlite3.Cursor) -> Union[dict[str, Any], list[Any]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L231)

Extract the result from the cursor based on the field definition.

**Arguments**:

- `cursor`: The SQLite cursor containing the query results.

**Returns**:

The extracted data, either a single row or a list of rows.

<a id="quixstreams.dataframe.joins.lookups.sqlite.SQLiteLookup"></a>

### SQLiteLookup

```python
class SQLiteLookup(BaseLookup[Union[SQLiteLookupField,
                                    SQLiteLookupQueryField]])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L244)

Lookup join implementation for enriching streaming data with data from a SQLite database.

This class queries a SQLite database for each field, using a persistent connection and per-field caching
based on a configurable TTL. The cache is a least recently used (LRU) cache with a configurable maximum size.

Example:

```python
    lookup = SQLiteLookup(path="/path/to/db.sqlite")
    fields = {"my_field": SQLiteLookupField(table="my_table", columns=["col2"], on="primary_key_col")}
    sdf = sdf.join_lookup(lookup, fields)
```

**Arguments**:

- `path`: Path to the SQLite database file.
- `cache_size`: Maximum number of fields to keep in the LRU cache. Default is 1000.

<a id="quixstreams.dataframe.joins.lookups.sqlite.SQLiteLookup.join"></a>

#### SQLiteLookup.join

```python
def join(fields: Mapping[str, Union[SQLiteLookupField,
                                    SQLiteLookupQueryField]], on: str,
         value: dict[str,
                     Any], key: Any, timestamp: int, headers: Any) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L342)

Enrich the message value in-place by querying SQLite for each field and caching results per TTL.

**Arguments**:

- `fields`: Mapping of field names to BaseSQLiteLookupField objects specifying how to extract and map enrichment data.
- `on`: The key used in the WHERE clause for SQLiteLookupField lookup.
- `value`: The message value.
- `key`: The message key.
- `timestamp`: The message timestamp.
- `headers`: The message headers.

**Returns**:

None. The input value dictionary is updated in-place with the enriched data.

<a id="quixstreams.dataframe.joins.lookups.sqlite.SQLiteLookup.cache_info"></a>

#### SQLiteLookup.cache\_info

```python
def cache_info() -> CacheInfo
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/sqlite.py#L382)

Get cache statistics for the SQLiteLookup LRU cache.

**Returns**:

A dictionary containing cache statistics: hits, misses, size, maxsize.

<a id="quixstreams.dataframe.joins.lookups.utils"></a>

## quixstreams.dataframe.joins.lookups.utils

<a id="quixstreams.dataframe.joins.lookups.utils.CacheInfo"></a>

### CacheInfo

```python
class CacheInfo(TypedDict)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/utils.py#L4)

Typed dictionary containing cache statistics for the LRU cache.

**Arguments**:

- `hits`: The number of cache hits.
- `misses`: The number of cache misses.
- `size`: The current size of the cache.
- `maxsize`: The maximum size of the cache.

<a id="quixstreams.dataframe.joins.lookups.buffer_envelope"></a>

## quixstreams.dataframe.joins.lookups.buffer\_envelope

The stored representation of one withheld record.

`get_interval()` returns values without their store keys, so everything needed
to emit a record later - arrival time, event timestamp, origin topic and offset
- travels inside the value.

Envelopes go through the store's own serializer, orjson by default, which
rejects shapes a record value may legitimately hold. The envelope lifts those
out on the way in and puts them back on the way out, addressing them **by path**
so that no shape a user can put in a value is mistaken for a marker:

- `bytes`, `bytearray` and `memoryview` are base64-encoded, recorded in
  `ENVELOPE_BYTES`. Header values are base64-encoded in place instead.
- `tuple`, `set` and `frozenset` become JSON arrays with their kind recorded in
  `ENVELOPE_CONTAINERS`. orjson encodes a tuple as an array by itself, and would
  return it as a `list`.
- `datetime`, `date` and `Decimal` become strings with their kind recorded in
  `ENVELOPE_SCALARS`: `isoformat()` for the first two, `str()` for `Decimal`.
  A `PostgresLookup` field writes these into the value from a `timestamptz` or
  a `numeric` column, after the point upstream normalization can reach.

Accepted losses: `bytearray` and `memoryview` come back as `bytes`, a subclass
(a `NamedTuple`, an `OrderedDict`) comes back as its builtin base, and a
`datetime` in a named zone comes back on the fixed offset that zone was at.

Out of reach of any encoding here: arbitrary objects, non-`str` dict keys,
integers outside 64 bits, reference cycles.

<a id="quixstreams.dataframe.joins.lookups.buffer_envelope.Emission"></a>

### Emission

```python
class Emission(NamedTuple)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_envelope.py#L92)

One record on its way downstream, with the origin to emit it under.

<a id="quixstreams.dataframe.joins.lookups.buffer_envelope.encode_envelope"></a>

#### encode\_envelope

```python
def encode_envelope(value: Any,
                    timestamp: int,
                    receive_ms: int,
                    headers: Any,
                    topic: Optional[str] = None,
                    offset: int = NO_OFFSET) -> dict[str, Any]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_envelope.py#L103)

Build the stored form of one record.

**Arguments**:

- `value`: The record value, after `lookup.join()` has run on it.
- `timestamp`: The record's event timestamp.
- `receive_ms`: Arrival time, the store key this is written under.
- `headers`: The record headers, mapping or pairs.
- `topic`: The topic the record came from.
- `offset`: The record's offset.

**Returns**:

The envelope, not yet offered to the store's serializer.

<a id="quixstreams.dataframe.joins.lookups.buffer_envelope.envelope_value"></a>

#### envelope\_value

```python
def envelope_value(envelope: Mapping[str, Any]) -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_envelope.py#L138)

**Arguments**:

- `envelope`: A stored envelope.

**Returns**:

The record value with its lifted shapes restored.

<a id="quixstreams.dataframe.joins.lookups.buffer_envelope.emit_tuple"></a>

#### emit\_tuple

```python
def emit_tuple(envelope: Mapping[str, Any], key: Any) -> Emission
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_envelope.py#L148)

**Arguments**:

- `envelope`: A stored envelope.
- `key`: The message key its prefix decodes to.

**Returns**:

The emission to hand downstream, carrying its own origin.

<a id="quixstreams.dataframe.joins.lookups.buffer_envelope.decode_headers"></a>

#### decode\_headers

```python
def decode_headers(envelope: Mapping[str, Any]) -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer_envelope.py#L164)

**Arguments**:

- `envelope`: A stored envelope.

**Returns**:

The headers in the shape they were received in, mapping or pairs.

<a id="quixstreams.dataframe.joins.lookups.buffer"></a>

## quixstreams.dataframe.joins.lookups.buffer

The public configuration surface of the lookup buffer. The record path lives in
`buffer_operator.py`, the clock-driven deadline pass in `buffer_tick.py`, the
stored form of a withheld record in `buffer_envelope.py` and the index of which
keys hold one in `buffer_state.py`.

<a id="quixstreams.dataframe.joins.lookups.buffer.LookupBuffer"></a>

### LookupBuffer

```python
class LookupBuffer()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer.py#L57)

Hold records whose lookup does not resolve yet, instead of enriching them
with field defaults or dropping them. Pass an instance to
`StreamingDataFrame.join_lookup(..., buffer=...)`.

A held record is released - enriched, in arrival order, with its own
timestamp, key and headers - by the next record under the same **message
key** whose lookup resolves, or by the Application's periodic tick once it
reaches `grace_ms`, whichever comes first. The tick means a partition with no
traffic at all still drains. A record whose configuration is already there
can overtake an older one under the same message key that is still waiting
for a different one.

Held records live in a changelog-backed state store, so a buffered
`join_lookup` makes the service stateful: it needs a state directory and, on
Quix Cloud, `state: {enabled: true}`.

<a id="quixstreams.dataframe.joins.lookups.buffer.LookupBuffer.__init__"></a>

#### LookupBuffer.\_\_init\_\_

```python
def __init__(grace_ms: Union[int, timedelta],
             is_resolved: Callable[[dict[str, Any]], bool],
             on_timeout: OnTimeout = "emit",
             max_buffered_per_key: int = 10_000,
             store_name: str = "lookup-buffer") -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer.py#L76)

**Arguments**:

- `grace_ms`: How long a record may wait for its configuration,
measured in wall-clock real time from the moment it enters the
operator, not in event time. An `int` is milliseconds.
- `is_resolved`: Predicate called with the record value after
`lookup.join()`, deciding whether the lookup succeeded. With
`QuixConfigurationService`, set its `unresolved_types_field` and pass
`lambda value: not value["__unresolved__"]`.
- `on_timeout`: What a record that reaches `grace_ms` unresolved gets:
`"emit"` sends it downstream carrying each field's declared
`default=`, `"drop"` discards it. Neither re-runs the lookup.
- `max_buffered_per_key`: Cap on records held per **message** key,
including the null key an unkeyed topic shares per partition. Also a
latency knob: one release re-joins a key's whole surviving buffer.
A record arriving at a full key is dropped and logged; it never
entered the buffer, so `on_timeout` does not apply to it.
- `store_name`: Name of the state store holding the buffer. Change it
if two buffered `join_lookup` calls share one stream.

**Raises**:

- `ValueError`: on a non-positive `grace_ms`, a non-callable
`is_resolved`, an unknown `on_timeout`, or a `max_buffered_per_key`
below 1.

<a id="quixstreams.dataframe.joins.lookups.buffer.LookupBuffer.validate_fields"></a>

#### LookupBuffer.validate\_fields

```python
def validate_fields(fields: Mapping[str, BaseField]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer.py#L150)

Reject at build time any field that would raise instead of buffering.

**Raises**:

- `ValueError`: if a field has no `default=`.

<a id="quixstreams.dataframe.joins.lookups.buffer.LookupBuffer.validate_key_deserializers"></a>

#### LookupBuffer.validate\_key\_deserializers

```python
def validate_key_deserializers(topics: Iterable[Topic]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer.py#L168)

Reject at build time a topic whose message keys cannot be stored.

`prefix_for_key()` raises on any key that is not `bytes`, `str` or
`None`, before the offset is stored: an uncommitted crash loop.

**Raises**:

- `ValueError`: if a topic's key deserializer is unbufferable.

<a id="quixstreams.dataframe.joins.lookups.buffer.LookupBuffer.register_store"></a>

#### LookupBuffer.register\_store

```python
def register_store(dataframe: "StreamingDataFrame") -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer.py#L188)

Register the timestamped store the buffer holds its records in.

<a id="quixstreams.dataframe.joins.lookups.buffer.LookupBuffer.callback"></a>

#### LookupBuffer.callback

```python
def callback(dataframe: "StreamingDataFrame", lookup: BaseLookup,
             fields: Mapping[str, BaseField],
             on: Callable[[dict[str, Any], Any], str]) -> BufferOperator
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/buffer.py#L213)

**Returns**:

The operator `join_lookup()` installs on the record path. Its
`tick` is registered as a periodic task by the caller.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models"></a>

## quixstreams.dataframe.joins.lookups.quix\_configuration\_service.models

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.EventMetadata"></a>

### EventMetadata

```python
class EventMetadata(TypedDict)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L20)

Metadata describing a configuration event.

**Arguments**:

- `type`: The configuration type.
- `target_key`: The target key for the configuration.
- `valid_from`: ISO8601 timestamp when this version becomes valid.
- `category`: The configuration category.
- `version`: The version number.
- `created_at`: ISO8601 timestamp when this version was created.
- `sha256sum`: SHA256 checksum of the configuration content.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.Event"></a>

### Event

```python
class Event(TypedDict)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L42)

A configuration event received from the configuration topic.

**Arguments**:

- `id`: The unique identifier for the configuration.
- `event`: The event type ("created", "updated", "deleted").
- `contentUrl`: URL to fetch the configuration content.
- `metadata`: Metadata about the configuration version.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.BaseField"></a>

### BaseField

```python
@dataclasses.dataclass(frozen=True)
class BaseField(LookupBaseField, ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L59)

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.BaseField.missing"></a>

#### BaseField.missing

```python
def missing() -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L63)

Return the default value for this field, or raise KeyError if no default is set.

**Raises**:

- `KeyError`: If no default value is set.

**Returns**:

Any: The default value.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.JSONField"></a>

### JSONField

```python
@dataclasses.dataclass(frozen=True)
class JSONField(BaseField)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L80)

Represents a field to extract from a configuration using JSONPath.

**Arguments**:

- `type`: The type of configuration this field belongs to.
- `default`: The default value if the field is missing (raises if not set).
- `jsonpath`: JSONPath expression to extract the value.
- `first_match_only`: If True, only the first match is returned; otherwise, all matches are returned.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.JSONField.parse"></a>

#### JSONField.parse

```python
def parse(id: str, version: int, content: bytes) -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L104)

Extract the value(s) from the configuration content using JSONPath.

**Arguments**:

- `id`: The configuration ID.
- `version`: The configuration version.
- `content`: The configuration content (parsed JSON).

**Raises**:

- `KeyError`: If the field is missing and no default is set.

**Returns**:

The extracted value(s).

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.BytesField"></a>

### BytesField

```python
@dataclasses.dataclass(frozen=True)
class BytesField(BaseField)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L131)

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.BytesField.parse"></a>

#### BytesField.parse

```python
def parse(id: str, version: int, content: bytes) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L132)

Extract the binary content from the configuration.

**Arguments**:

- `id`: The configuration ID.
- `version`: The configuration version.
- `content`: The binary content (as bytes).

**Returns**:

The binary content.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.ConfigurationVersion"></a>

### ConfigurationVersion

```python
@dataclasses.dataclass(frozen=True)
class ConfigurationVersion()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L146)

Represents a specific version of a configuration.

This class is designed to be immutable (frozen) and hashable so it can be safely used as a key in an LRU cache.
The `retry_count` and `retry_at` attributes are intentionally excluded from the hash calculation and immutability,
because they are mutable fields used for tracking API retry logic. These fields are not relevant for caching or equality,
and should be updated by calling `__setattr__` directly, since the dataclass is otherwise frozen.

**Arguments**:

- `id`: The configuration ID.
- `version`: The version number.
- `contentUrl`: URL to fetch the configuration content.
- `sha256sum`: SHA256 checksum of the configuration content.
- `valid_from`: Timestamp (ms) when this version becomes valid.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.ConfigurationVersion.valid_from"></a>

#### valid\_from

timestamp ms

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.ConfigurationVersion.from_event"></a>

#### ConfigurationVersion.from\_event

```python
@classmethod
def from_event(cls, event: Event) -> "ConfigurationVersion"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L171)

Create a ConfigurationVersion from an Event.

**Arguments**:

- `event`: The event containing configuration version data.

**Returns**:

ConfigurationVersion: The created configuration version.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.ConfigurationVersion.success"></a>

#### ConfigurationVersion.success

```python
def success() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L200)

Mark the configuration version fetch as successful.

Resets the retry count and retry time, so future fetch attempts will not be delayed.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.ConfigurationVersion.failed"></a>

#### ConfigurationVersion.failed

```python
def failed() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L209)

Mark the configuration version fetch as failed.

Increments the retry count and sets the next retry time using exponential backoff,
capped by VERSION_RETRY_MAX_DELAY.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.Configuration"></a>

### Configuration

```python
@dataclasses.dataclass
class Configuration()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L225)

Represents a configuration with multiple versions and provides logic to select the valid version for a given timestamp.

**Arguments**:

- `versions`: All versions of this configuration, keyed by version number.
- `version`: The currently valid version (cached).
- `next_version`: The next version to become valid (cached).
- `previous_version`: The previous version before the current one (cached).

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.Configuration.from_event"></a>

#### Configuration.from\_event

```python
@classmethod
def from_event(cls, event: Event) -> "Configuration"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L241)

Create a Configuration from an Event.

**Arguments**:

- `event`: The event containing configuration data.

**Returns**:

Configuration: The created configuration.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.Configuration.add_version"></a>

#### Configuration.add\_version

```python
def add_version(version: ConfigurationVersion) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L252)

Add or update a version in this configuration.

**Arguments**:

- `version`: The version to add.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.models.Configuration.find_valid_version"></a>

#### Configuration.find\_valid\_version

```python
def find_valid_version(timestamp: int) -> Optional[ConfigurationVersion]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/models.py#L264)

Find the valid configuration version for a given timestamp.

**Arguments**:

- `timestamp`: The timestamp (ms) to check.

**Returns**:

Optional[ConfigurationVersion]: The valid version, or None if not found.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.lookup"></a>

## quixstreams.dataframe.joins.lookups.quix\_configuration\_service.lookup

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.lookup.Lookup"></a>

### Lookup

```python
class Lookup(BaseLookup[BaseField])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/lookup.py#L40)

Lookup join implementation for enriching streaming data with configuration data from a Kafka topic.

This class listens to configuration events from a Kafka topic connected to the Quix Configuration Service,
manages configuration versions, fetches and caches configuration content (including from URLs), and provides
enrichment for incoming records by joining them with the appropriate configuration fields based on type, key,
and timestamp.

Usage:
- Instantiate with a configuration topic and (optionally) application config or connection details.
- Use as the `lookup` argument in `StreamingDataFrame.join_lookup()` with a mapping of field names to Field objects.
- The `join` method is called for each record to enrich, updating the record in-place with configuration data.

Features:
- Handles configuration creation, update, and deletion events.
- Supports versioned configurations and time-based lookups.
- Fetches configuration content from URLs and caches results for performance.
- Provides fallback behavior if configuration or content is missing.

**Example**:

  lookup = Lookup(topic, app_config=app.config)
  sdf = sdf.join_lookup(lookup, fields)
  

**Raises**:

- `RuntimeError` - if the configuration consumer fails before the topic is fully read.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.lookup.Lookup.json_field"></a>

#### Lookup.json\_field

```python
def json_field(jsonpath: str,
               type: str,
               first_match_only: bool = True,
               default: Any = RAISE_ON_MISSING) -> JSONField
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/lookup.py#L142)

Create a JSON field for extracting values from configuration content using JSONPath.

**Arguments**:

- `jsonpath`: The JSONPath expression to extract the value.
- `type`: The configuration type.
- `first_match_only`: If True, only the first match is returned, otherwise all matches are returned.
- `default`: The default value if the field is missing.

**Returns**:

A JSONField instance.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.lookup.Lookup.bytes_field"></a>

#### Lookup.bytes\_field

```python
def bytes_field(type: str, default: Any = RAISE_ON_MISSING) -> BytesField
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/lookup.py#L166)

Create a bytes field for extracting binary content from configuration.

**Arguments**:

- `type`: The configuration type.
- `default`: The default value if the field is missing.

**Returns**:

A BytesField instance.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.lookup.Lookup.cache_info"></a>

#### Lookup.cache\_info

```python
def cache_info() -> CacheInfo
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/lookup.py#L411)

Get information about the cache.

**Returns**:

dict[str, int]: A dictionary containing cache information.
- "hits": Number of cache hits.
- "misses": Number of cache misses.
- "size": Current size of the cache.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.lookup.Lookup.join"></a>

#### Lookup.join

```python
def join(fields: Mapping[str, BaseField], on: Union[str, bytes],
         value: dict[str, Any], key: Any, timestamp: int,
         headers: HeadersMapping) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/lookup.py#L423)

Enrich the message with configuration data from the Quix Configuration Service.

This method determines the appropriate configuration version for each field type, fetching the relevant configuration data, and updating the input value dictionary in-place with the enriched results.
If a configuration version is not found or content retrieval fails, the corresponding fields are set to their missing values.

**Arguments**:

- `fields`: Mapping of field names to Field objects specifying how to extract and parse configuration data.
- `on`: The key used to identify the target configuration for enrichment.
Configuration target keys are strings, so `bytes` are decoded as UTF-8.
Invalid bytes are replaced rather than raised on, so such a key can only
match the `*` configuration. Any other type is matched as `str(on)`, and
a warning is logged the first time that happens.
- `value`: The message value to be updated with enriched configuration values.
- `key`: The message key.
- `timestamp`: The message timestamp, used to select the appropriate configuration version.
- `headers`: The message headers.

**Returns**:

None. The input value dictionary is updated in-place with the enriched configuration data.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.cache"></a>

## quixstreams.dataframe.joins.lookups.quix\_configuration\_service.cache

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.cache.VersionDataLRU"></a>

### VersionDataLRU

```python
class VersionDataLRU()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/cache.py#L10)

Least Recently Used (LRU) cache for configuration version data.

This class caches the results of a function that generates data for a given
ConfigurationVersion and a set of Fields, up to a maximum size. When the cache
exceeds the maximum size, the least recently used item is evicted.

**Arguments**:

- `func`: The function to cache. It should take a ConfigurationVersion (or None)
and a dictionary of Field objects, and return the computed data.
- `maxsize`: The maximum number of items to cache. Defaults to 128.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.cache.VersionDataLRU.remove"></a>

#### VersionDataLRU.remove

```python
def remove(version: Optional[ConfigurationVersion],
           fields: dict[str, BaseField]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/cache.py#L63)

Remove the cached data for the given version and fields, if present.

**Arguments**:

- `version`: The configuration version to remove from the cache.
- `fields`: The fields to remove from the cache.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.cache.VersionDataLRU.info"></a>

#### VersionDataLRU.info

```python
def info() -> CacheInfo
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/quix_configuration_service/cache.py#L76)

Get cache statistics.

**Returns**:

A dictionary containing cache statistics.

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service"></a>

## quixstreams.dataframe.joins.lookups.quix\_configuration\_service

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.environment"></a>

## quixstreams.dataframe.joins.lookups.quix\_configuration\_service.environment

<a id="quixstreams.dataframe.joins.lookups.quix_configuration_service.environment.VERSION_RETRY_MAX_DELAY"></a>

#### VERSION\_RETRY\_MAX\_DELAY

seconds (10 minutes)

<a id="quixstreams.dataframe.joins.lookups.base"></a>

## quixstreams.dataframe.joins.lookups.base

<a id="quixstreams.dataframe.joins.lookups.base.BaseLookup"></a>

### BaseLookup

```python
class BaseLookup(abc.ABC, Generic[F])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/base.py#L10)

Abstract base class for implementing custom lookup join strategies for data enrichment in streaming dataframes.

This class defines the interface for lookup joins, where incoming records are enriched with external data based on a key and
a set of fields. Subclasses should implement the `join` method to specify how enrichment is performed.

Typical usage involves passing an instance of a subclass to `StreamingDataFrame.join_lookup`, along with a mapping of field names
to BaseField instances that describe how to extract or map enrichment data.

**Example**:

  class MyLookup(BaseLookup[MyField]):
  def join(self, fields, on, value, key, timestamp, headers):
  # Custom enrichment logic here
  ...

<a id="quixstreams.dataframe.joins.lookups.base.BaseLookup.join"></a>

#### BaseLookup.join

```python
@abc.abstractmethod
def join(fields: Mapping[str, F], on: str, value: dict[str, Any], key: Any,
         timestamp: int, headers: HeadersMapping) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/base.py#L28)

Perform a lookup join operation to enrich the provided value with data from the specified fields.

**Arguments**:

- `fields`: Mapping of field names to Field objects specifying how to extract and parse configuration data.
- `on`: The key used to fetch data in the lookup.
- `value`: The message value to be updated with enriched configuration values.
- `key`: The message key.
- `timestamp`: The message timestamp, used to select the appropriate configuration version.
- `headers`: The message headers.

**Returns**:

None. The input value dictionary is updated in-place with the enriched configuration data.

<a id="quixstreams.dataframe.joins.lookups.base.BaseField"></a>

### BaseField

```python
@dataclasses.dataclass(frozen=True)
class BaseField(abc.ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/lookups/base.py#L53)

Abstract base dataclass for defining a field used in lookup joins.

Subclasses should specify the structure, metadata, and extraction/mapping logic required for a field
to participate in a lookup join operation. Fields are used to describe how enrichment data is mapped
into the target record during a lookup join.

<a id="quixstreams.dataframe.joins.join_interval"></a>

## quixstreams.dataframe.joins.join\_interval

<a id="quixstreams.dataframe.joins.join_interval.IntervalJoin"></a>

### IntervalJoin

```python
class IntervalJoin(Join)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/join_interval.py#L19)

A join that matches records based on time intervals.

This join type allows matching records from two topics that fall within specified
time intervals of each other. For each record, it looks for matches within a
backward and forward time window.

<a id="quixstreams.dataframe.joins"></a>

## quixstreams.dataframe.joins

<a id="quixstreams.dataframe.joins.utils"></a>

## quixstreams.dataframe.joins.utils

<a id="quixstreams.dataframe.joins.utils.keep_left_merger"></a>

#### keep\_left\_merger

```python
def keep_left_merger(left: Optional[Mapping],
                     right: Optional[Mapping]) -> dict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/utils.py#L4)

Merge two dictionaries, preferring values from the left dictionary

<a id="quixstreams.dataframe.joins.utils.keep_right_merger"></a>

#### keep\_right\_merger

```python
def keep_right_merger(left: Optional[Mapping],
                      right: Optional[Mapping]) -> dict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/utils.py#L13)

Merge two dictionaries, preferring values from the right dictionary

<a id="quixstreams.dataframe.joins.utils.raise_merger"></a>

#### raise\_merger

```python
def raise_merger(left: Optional[Mapping], right: Optional[Mapping]) -> dict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/joins/utils.py#L22)

Merge two dictionaries and raise an error if overlapping keys detected

<a id="quixstreams.dataframe.joins.base"></a>

## quixstreams.dataframe.joins.base

<a id="quixstreams.dataframe.joins.join_asof"></a>

## quixstreams.dataframe.joins.join\_asof

<a id="quixstreams.dataframe.exceptions"></a>

## quixstreams.dataframe.exceptions

<a id="quixstreams.dataframe.windows.sliding"></a>

## quixstreams.dataframe.windows.sliding

<a id="quixstreams.dataframe.windows.sliding.SlidingWindow"></a>

### SlidingWindow

```python
class SlidingWindow(FixedTimeWindow)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/sliding.py#L16)

<a id="quixstreams.dataframe.windows.sliding.SlidingWindow.process_window"></a>

#### SlidingWindow.process\_window

```python
def process_window(
    value: Any, key: Any, timestamp_ms: int, headers: Any,
    transaction: WindowedPartitionTransaction
) -> tuple[Iterable[WindowKeyResult], Iterable[WindowKeyResult]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/sliding.py#L33)

The algorithm is based on the concept that each message
is associated with a left and a right window.

Left Window:
- Begins at message timestamp - window size
- Ends at message timestamp

Right Window:
- Begins at message timestamp + 1 ms
- Ends at message timestamp + 1 ms + window size

For example, for a window size of 10 and a message A arriving at timestamp 26:

0        10        20        30        40        50        60
----|---------|---------|---------|---------|---------|---------|--->
A
left window ->    |---------||---------|    <- right window
16      26  27      37

The algorithm scans backward through the window store:
- Starting at: start_time = message timestamp + 1 ms (the right window's start time)
- Ending at: start_time = message timestamp - 2 * window size

During this traversal, the algorithm performs the following actions:

1. Determine if the right window should be created.
If yes, locate the existing aggregation to copy to the new window.
2. Determine if the right window of the previous record should be created.
If yes, locate the existing aggregation and combine it with the incoming message.
3. Locate and update the left window if it exists.
4. If the left window does not exist, create it. Locate the existing
aggregation and combine it with the incoming message.
5. Locate and update all existing windows to which the new message belongs.

**Notes**:

  For collection aggregations (created using .collect()), the behavior is special:
  Windows are persisted with empty values (None) only to preserve their start and
  end times. The actual values are collected separately and combined during
  the window expiration step.

<a id="quixstreams.dataframe.windows.definitions"></a>

## quixstreams.dataframe.windows.definitions

<a id="quixstreams.dataframe.windows.definitions.WindowDefinition"></a>

### WindowDefinition

```python
class WindowDefinition(abc.ABC, Generic[WindowT])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/definitions.py#L61)

<a id="quixstreams.dataframe.windows.definitions.WindowDefinition.sum"></a>

#### WindowDefinition.sum

```python
def sum() -> WindowT
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/definitions.py#L86)

Configure the window to aggregate data by summing up values within

each window period.

**Returns**:

an instance of `FixedTimeWindow` configured to perform sum aggregation.

<a id="quixstreams.dataframe.windows.definitions.WindowDefinition.count"></a>

#### WindowDefinition.count

```python
def count() -> WindowT
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/definitions.py#L99)

Configure the window to aggregate data by counting the number of values

within each window period.

**Returns**:

an instance of `FixedTimeWindow` configured to perform record count.

<a id="quixstreams.dataframe.windows.definitions.WindowDefinition.mean"></a>

#### WindowDefinition.mean

```python
def mean() -> WindowT
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/definitions.py#L112)

Configure the window to aggregate data by calculating the mean of the values

within each window period.

**Returns**:

an instance of `FixedTimeWindow` configured to calculate the mean
of the values.

<a id="quixstreams.dataframe.windows.definitions.WindowDefinition.reduce"></a>

#### WindowDefinition.reduce

```python
def reduce(reducer: Callable[[Any, Any], Any],
           initializer: Callable[[Any], Any],
           merger: Optional[Callable[[Any, Any], Any]] = None) -> WindowT
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/definitions.py#L126)

Configure the window to perform a custom aggregation using `reducer`

and `initializer` functions.

Example Snippet:
```python
sdf = StreamingDataFrame(...)

# Using "reduce()" to calculate multiple aggregates at once
def reducer(agg: dict, current: int):
    aggregated = {
        'min': min(agg['min'], current),
        'max': max(agg['max'], current),
        'count': agg['count'] + 1
    }
    return aggregated

def initializer(current) -> dict:
    return {'min': current, 'max': current, 'count': 1}

window = (
    sdf.tumbling_window(duration_ms=1000)
    .reduce(reducer=reducer, initializer=initializer)
    .final()
)
```

**Arguments**:

- `reducer`: A function that takes two arguments
(the accumulated value and a new value) and returns a single value.
The returned value will be saved to the state store and sent downstream.
- `initializer`: A function to call for every first element of the window.
This function is used to initialize the aggregation within a window.
- `merger`: A function that takes two accumulated values and returns a
single one. Required by session windows only, which may merge two open
sessions when a late event bridges them. The `reducer` cannot be reused
here because it takes a raw value, not a second accumulated value.
Default - `None`.

**Returns**:

A window configured to perform custom reduce aggregation on the data.

<a id="quixstreams.dataframe.windows.definitions.WindowDefinition.max"></a>

#### WindowDefinition.max

```python
def max() -> WindowT
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/definitions.py#L184)

Configure a window to aggregate the maximum value within each window period.

**Returns**:

an instance of `FixedTimeWindow` configured to calculate the maximum
value within each window period.

<a id="quixstreams.dataframe.windows.definitions.WindowDefinition.min"></a>

#### WindowDefinition.min

```python
def min() -> WindowT
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/definitions.py#L197)

Configure a window to aggregate the minimum value within each window period.

**Returns**:

an instance of `FixedTimeWindow` configured to calculate the maximum
value within each window period.

<a id="quixstreams.dataframe.windows.definitions.WindowDefinition.collect"></a>

#### WindowDefinition.collect

```python
def collect() -> WindowT
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/definitions.py#L210)

Configure the window to collect all values within each window period into a

list, without performing any aggregation.

This method is useful when you need to gather all raw values that fall
within a window period for further processing or analysis.

Example Snippet:
```python
# Collect all values in 1-second windows
window = sdf.tumbling_window(duration_ms=1000).collect()
# Each window will contain a list of all values that occurred
# within that second
```

**Returns**:

an instance of `FixedTimeWindow` configured to collect all values
within each window period.

<a id="quixstreams.dataframe.windows.definitions.SessionWindowDefinition"></a>

### SessionWindowDefinition

```python
class SessionWindowDefinition(WindowDefinition)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/definitions.py#L589)

Definition for session windows that group events by activity sessions.

Session windows group events separated by no more than `inactivity_gap_ms`.
A session starts with the first event and extends each time a new event arrives
within the inactivity gap. The session closes once the watermark passes
`last event + 2 * inactivity_gap_ms + grace_ms` - the point at which no
admissible out-of-order event can extend it any more.

<a id="quixstreams.dataframe.windows.session"></a>

## quixstreams.dataframe.windows.session

<a id="quixstreams.dataframe.windows.session.SessionWindow"></a>

### SessionWindow

```python
class SessionWindow(TimeWindow)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/session.py#L27)

Session window groups events separated by no more than `inactivity_gap_ms`.

A session starts with the first event and extends every time another event
arrives within `inactivity_gap_ms` of the session's boundaries. For a given
message key the stored sessions are always **maximal, disjoint and
non-adjacent**: no two events more than one gap apart share a session, and two
consecutive sessions are always more than one gap apart. An out-of-order event
that falls within one gap of two open sessions **merges** them.

Sessions are stored and emitted half-open, `[start, end)`, like every other
window type: `end` is the timestamp of the last event plus one.

An event is late only when `ts < watermark - gap - grace`, and a session
closes once the watermark passes `last event + 2 * gap + grace`. The two
bounds differ by one gap because the earliest admissible event, arriving at
`watermark - gap - grace`, can still extend a session whose last event is one
gap before it. `grace_ms` only delays closing; it never affects which session
an event joins.

<a id="quixstreams.dataframe.windows.session.SessionWindow.expire_by_key"></a>

#### SessionWindow.expire\_by\_key

```python
def expire_by_key(key: Any, state: WindowedState, close_before: int,
                  collect: bool) -> list[WindowKeyResult]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/session.py#L214)

Close every session of a single key whose `end <= close_before`.

Sessions of one key are disjoint, so their `end` increases along start
order and the closable ones form a prefix of that order: the scan starts at
the persisted cursor and stops at the first session that is still open.

**Arguments**:

- `key`: The message key whose sessions are closed.
- `state`: The windowed state scoped to `key`.
- `close_before`: Sessions ending at or below this value are closed.
- `collect`: If True, collected values are attached and then deleted.

**Returns**:

The closed sessions, with their deletes already applied.

<a id="quixstreams.dataframe.windows.session.SessionWindow.expire_by_partition"></a>

#### SessionWindow.expire\_by\_partition

```python
def expire_by_partition(transaction: WindowedPartitionTransaction,
                        watermark: int, close_before: int, collect: bool,
                        message_key: Any) -> list[WindowKeyResult]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/session.py#L261)

Close the due sessions of every key in the partition.

A persisted checkpoint - the earliest watermark value at which some session
in the partition may close - gates the sweep, so the common per-message
cost is `O(1)`. An unset checkpoint means "sweep unconditionally". Between
sweeps the checkpoint is only ever lowered, and each sweep recomputes it.

>***NOTE:*** A sweep itself costs one pass over the stored window keys to
enumerate prefixes, plus one seek per prefix to expire.

**Arguments**:

- `transaction`: The windowed partition transaction to sweep.
- `watermark`: The current partition watermark.
- `close_before`: Sessions ending at or below this value are closed.
- `collect`: If True, collected values are attached and then deleted.
- `message_key`: The key of the record being processed, passed to
`key_from_prefix()` to map each swept prefix back to a message key.

**Returns**:

The closed sessions of every key, with their deletes applied.

<a id="quixstreams.dataframe.windows"></a>

## quixstreams.dataframe.windows

<a id="quixstreams.dataframe.windows.time_based"></a>

## quixstreams.dataframe.windows.time\_based

<a id="quixstreams.dataframe.windows.time_based.TimeWindow"></a>

### TimeWindow

```python
class TimeWindow(Window)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/time_based.py#L43)

<a id="quixstreams.dataframe.windows.time_based.TimeWindow.final"></a>

#### TimeWindow.final

```python
def final(
        closing_strategy: ClosingStrategyValues = "key"
) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/time_based.py#L59)

Apply the window aggregation and return results only when the windows are

closed.

The format of returned windows:
```python
{
    "start": <window start time in milliseconds>,
    "end": <window end time in milliseconds>,
    "value: <aggregated window value>,
}
```

The individual window is closed when the event time
(the maximum observed timestamp across the partition) passes
its end timestamp + grace period.
The closed windows cannot receive updates anymore and are considered final.

**Arguments**:

- `closing_strategy`: the strategy to use when closing windows.
Possible values:
- `"key"` - messages advance time and close windows with the same key.
If some message keys appear irregularly in the stream, the latest windows can remain unprocessed until a message with the same key is received.
- `"partition"` - messages advance time and close windows for the whole partition to which this message key belongs.
If timestamps between keys are not ordered, it may increase the number of discarded late messages.
Default - `"key"`.

<a id="quixstreams.dataframe.windows.time_based.TimeWindow.current"></a>

#### TimeWindow.current

```python
def current(
        closing_strategy: ClosingStrategyValues = "key"
) -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/time_based.py#L91)

Apply the window transformation to the StreamingDataFrame to return results

for each updated window.

The format of returned windows:
```python
{
    "start": <window start time in milliseconds>,
    "end": <window end time in milliseconds>,
    "value: <aggregated window value>,
}
```

This method processes streaming data and returns results as they come,
regardless of whether the window is closed or not.

**Arguments**:

- `closing_strategy`: the strategy to use when closing windows.
Possible values:
- `"key"` - messages advance time and close windows with the same key.
If some message keys appear irregularly in the stream, the latest windows can remain unprocessed until a message with the same key is received.
- `"partition"` - messages advance time and close windows for the whole partition to which this message key belongs.
If timestamps between keys are not ordered, it may increase the number of discarded late messages.
Default - `"key"`.

<a id="quixstreams.dataframe.windows.count_based"></a>

## quixstreams.dataframe.windows.count\_based

<a id="quixstreams.dataframe.windows.count_based.CountWindow"></a>

### CountWindow

```python
class CountWindow(Window)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/count_based.py#L38)

<a id="quixstreams.dataframe.windows.count_based.CountWindow.process_window"></a>

#### CountWindow.process\_window

```python
def process_window(
    value: Any, key: Any, timestamp_ms: int, headers: Any,
    transaction: WindowedPartitionTransaction[str, CountWindowsData]
) -> tuple[Iterable[WindowKeyResult], Iterable[WindowKeyResult]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/count_based.py#L56)

Count based windows are different from time based windows as we don't
have a clear indicator on when a window starts, it depends on the
previous window. On the other hand there is a clear marker on when it
must end, we can close the window as soon as the window is full.

As count windows can't rely on ordered timestamps, collection need
another way to generate ordered ids. We can use a per-key counter for
that, each incoming message will increment the key counter. Collection
window then only need to know at what id they start, how many messages
to get on completion and how many messages can be safely deleted.

We can further optimise this by removing the global counter and relying
on the previous window state to compute a message id. For example, if
an active window starts at msg id 32 and has a count of 3 it means the
next free msg id is 35 (32 + 3).

For tumbling windows there is no window overlap so we can't rely on that
optimisation. Instead the msg id reset to 0 on every new window.

<a id="quixstreams.dataframe.windows.base"></a>

## quixstreams.dataframe.windows.base

<a id="quixstreams.dataframe.windows.base.Window"></a>

### Window

```python
class Window(abc.ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/base.py#L48)

<a id="quixstreams.dataframe.windows.base.Window.final"></a>

#### Window.final

```python
def final() -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/base.py#L105)

Apply the window aggregation and return results only when the windows are
closed.

The format of returned windows:
```python
{
    "start": <window start time in milliseconds>,
    "end": <window end time in milliseconds>,
    "value: <aggregated window value>,
}
```

The individual window is closed when the event time
(the maximum observed timestamp across the partition) passes
its end timestamp + grace period.
The closed windows cannot receive updates anymore and are considered final.

>***NOTE:*** Windows can be closed only within the same message key.
If some message keys appear irregularly in the stream, the latest windows
can remain unprocessed until the message the same key is received.

<a id="quixstreams.dataframe.windows.base.Window.current"></a>

#### Window.current

```python
def current() -> "StreamingDataFrame"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/base.py#L152)

Apply the window transformation to the StreamingDataFrame to return results
for each updated window.

The format of returned windows:
```python
{
    "start": <window start time in milliseconds>,
    "end": <window end time in milliseconds>,
    "value: <aggregated window value>,
}
```

This method processes streaming data and returns results as they come,
regardless of whether the window is closed or not.

<a id="quixstreams.dataframe.windows.base.SingleAggregationWindowMixin"></a>

### SingleAggregationWindowMixin

```python
class SingleAggregationWindowMixin()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/base.py#L241)

DEPRECATED: Use MultiAggregationWindowMixin instead.

Single aggregation window mixin for windows with a single aggregation or collection.
Store aggregated value directly in the window value.

<a id="quixstreams.dataframe.windows.base.get_window_ranges"></a>

#### get\_window\_ranges

```python
def get_window_ranges(timestamp_ms: int,
                      duration_ms: int,
                      step_ms: Optional[int] = None) -> Deque[tuple[int, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/base.py#L477)

Get a list of window ranges for the given timestamp.

**Arguments**:

- `timestamp_ms`: timestamp in milliseconds
- `duration_ms`: window duration in milliseconds
- `step_ms`: window step in milliseconds for hopping windows, optional.

**Returns**:

a list of (<start>, <end>) tuples

<a id="quixstreams.dataframe.windows.aggregations"></a>

## quixstreams.dataframe.windows.aggregations

<a id="quixstreams.dataframe.windows.aggregations.BaseAggregator"></a>

### BaseAggregator

```python
class BaseAggregator(ABC, Generic[S])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L36)

Base class for window aggregation.

Subclass it to implement custom aggregations.

An Aggregator reduce incoming items into a single value or group of values. When the window
is closed the aggregator produce a result based on the reduced value.

To store all incoming items without reducing them use a `Collector`.

<a id="quixstreams.dataframe.windows.aggregations.BaseAggregator.state_suffix"></a>

#### BaseAggregator.state\_suffix

```python
@property
@abstractmethod
def state_suffix() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L50)

The state suffix is used to store the aggregation state in the window.

The complete state key is built using the result column name and this suffix.
If these values change, the state key will also change, and the aggregation state will restart from zero.

Aggregations should change the state suffix when their parameters change to avoid
conflicts with previous state values.

<a id="quixstreams.dataframe.windows.aggregations.BaseAggregator.initialize"></a>

#### BaseAggregator.initialize

```python
@abstractmethod
def initialize() -> S
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L63)

This method is triggered once to build the aggregation starting value.
It should return the initial value for the aggregation.

<a id="quixstreams.dataframe.windows.aggregations.BaseAggregator.agg"></a>

#### BaseAggregator.agg

```python
@abstractmethod
def agg(old: S, new: Any, timestamp: int) -> S
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L71)

This method is trigged when a window is updated with a new value.
It should return the updated aggregated value.

<a id="quixstreams.dataframe.windows.aggregations.BaseAggregator.result"></a>

#### BaseAggregator.result

```python
@abstractmethod
def result(value: S) -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L79)

This method is triggered when a window is closed.
It should return the final aggregation result.

<a id="quixstreams.dataframe.windows.aggregations.BaseAggregator.merge"></a>

#### BaseAggregator.merge

```python
def merge(a: S, b: S) -> S
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L86)

Combine the aggregation states of two windows that are being merged into one.

Only session windows call this method: an out-of-order event that falls
within the inactivity gap of two open sessions bridges them, and the two
aggregation states have to be combined. `a` is the state of the session that
starts earlier in event time, `b` the state of the session that starts later;
the two sessions never overlap.

**Arguments**:

- `a`: The state of the session that starts earlier in event time.
- `b`: The state of the session that starts later in event time.

**Raises**:

- `NotImplementedError`: if the aggregator does not implement merging,
in which case it cannot be used with `session_window()`.

**Returns**:

The combined state.

<a id="quixstreams.dataframe.windows.aggregations.BaseAggregator.mergeable"></a>

#### BaseAggregator.mergeable

```python
@property
def mergeable() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L108)

Whether this aggregator can be used with session windows.

True when `merge()` is overridden.

<a id="quixstreams.dataframe.windows.aggregations.Aggregator"></a>

### Aggregator

```python
class Aggregator(BaseAggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L117)

Implementation of the `BaseAggregator` interface.

Provides default implementations for the `state_suffix` property.

<a id="quixstreams.dataframe.windows.aggregations.Count"></a>

### Count

```python
class Count(Aggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L134)

Use `Count()` to aggregate the total number of events  within each window period..

<a id="quixstreams.dataframe.windows.aggregations.Sum"></a>

### Sum

```python
class Sum(Aggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L161)

Use `Sum()` to aggregate the sum of the events, or a column of the events, within each window period.

**Arguments**:

- `column`: The column to sum. Use `None` to sum the whole message.
Default - `None`

<a id="quixstreams.dataframe.windows.aggregations.Mean"></a>

### Mean

```python
class Mean(Aggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L188)

Use `Mean()` to aggregate the mean of the events, or a column of the events, within each window period.

**Arguments**:

- `column`: The column to mean. Use `None` to mean the whole message.
Default - `None`

<a id="quixstreams.dataframe.windows.aggregations.Max"></a>

### Max

```python
class Max(Aggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L219)

Use `Max()` to aggregate the max of the events, or a column of the events, within each window period.

**Arguments**:

- `column`: The column to max. Use `None` to max the whole message.
Default - `None`

<a id="quixstreams.dataframe.windows.aggregations.Min"></a>

### Min

```python
class Min(Aggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L251)

Use `Min()` to aggregate the min of the events, or a column of the events, within each window period.

**Arguments**:

- `column`: The column to min. Use `None` to min the whole message.
Default - `None`

<a id="quixstreams.dataframe.windows.aggregations.Earliest"></a>

### Earliest

```python
class Earliest(Aggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L283)

Use `Earliest()` to get the event (or its column) with the smallest timestamp within each window period.

**Arguments**:

- `column`: The column to aggregate. Use `None` to earliest the whole message.
Default - `None`

<a id="quixstreams.dataframe.windows.aggregations.Latest"></a>

### Latest

```python
class Latest(Aggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L323)

Use `Latest()` to get the event (or its column) with the latest timestamp within each window period.

**Arguments**:

- `column`: The column to aggregate. Use `None` to latest the whole message.
Default - `None`

<a id="quixstreams.dataframe.windows.aggregations.First"></a>

### First

```python
class First(Aggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L363)

Use `First()` to get the first event, or a column of the event, within each window period.

This aggregation works based on the processing order.

>***NOTE:*** Processing order is not recoverable across a session merge, so
`First()` falls back to **session order** and keeps the earlier session's
value. Use `Earliest()` when the result must be order-independent.

**Arguments**:

- `column`: The column to aggregate. Use `None` to first the whole message.
Default - `None`

<a id="quixstreams.dataframe.windows.aggregations.Last"></a>

### Last

```python
class Last(Aggregator)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L394)

Use `Last()` to get the last event, or a column of the event, within each window period.

This aggregation works based on the processing order.

>***NOTE:*** Processing order is not recoverable across a session merge, so
`Last()` falls back to **session order** and keeps the later session's value.
Use `Latest()` when the result must be order-independent.

**Arguments**:

- `column`: The column to aggregate. Use `None` to last the whole message.
Default - `None`

<a id="quixstreams.dataframe.windows.aggregations.Reduce"></a>

### Reduce

```python
class Reduce(Aggregator, Generic[R])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L428)

`Reduce()` allows you to perform complex aggregations using custom "reducer" and "initializer" functions.

**Arguments**:

- `reducer`: A function combining the accumulated state with a new value.
- `initializer`: A function building the state from the first value.
- `merger`: A function combining two accumulated states, required only for
session windows. The reducer cannot be reused for this because it takes a
raw value, not a second state. Subclasses may override `merge()` directly
instead. Default - `None`.

<a id="quixstreams.dataframe.windows.aggregations.Reduce.mergeable"></a>

#### Reduce.mergeable

```python
@property
def mergeable() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L469)

Whether this aggregator can be used with session windows.

True when a `merger=` function was supplied or when a subclass overrides
`merge()` directly.

**Raises**:

- `InvalidOperation`: if both are given, since method resolution
makes the `merge()` override take precedence over `merger=`.

<a id="quixstreams.dataframe.windows.aggregations.BaseCollector"></a>

### BaseCollector

```python
class BaseCollector(ABC, Generic[I])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L492)

Base class for window collections.

Subclass it to implement custom collections.

A Collector store incoming items un-modified in an optimized way.

To reduce incoming items as they come in use an `Aggregator`.

<a id="quixstreams.dataframe.windows.aggregations.BaseCollector.column"></a>

#### BaseCollector.column

```python
@property
@abstractmethod
def column() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L505)

The column to collect.

Use `None` to collect the whole message.

<a id="quixstreams.dataframe.windows.aggregations.BaseCollector.result"></a>

#### BaseCollector.result

```python
@abstractmethod
def result(items: Iterable[I]) -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L514)

This method is triggered when a window is closed.
It should return the final collection result.

<a id="quixstreams.dataframe.windows.aggregations.Collector"></a>

### Collector

```python
class Collector(BaseCollector)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L522)

Implementation of the `BaseCollector` interface.

Provides a default implementation for the `column` property.

<a id="quixstreams.dataframe.windows.aggregations.Collect"></a>

### Collect

```python
class Collect(Collector)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/dataframe/windows/aggregations.py#L537)

Use `Collect()` to gather all events within each window period. into a list.

**Arguments**:

- `column`: The column to collect. Use `None` to collect the whole message.
Default - `None`

<a id="quixstreams.internal_producer"></a>

## quixstreams.internal\_producer

<a id="quixstreams.internal_producer.KafkaProducerTransactionAlreadyActive"></a>

### KafkaProducerTransactionAlreadyActive

```python
class KafkaProducerTransactionAlreadyActive(QuixException)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_producer.py#L61)

Raised when ``begin_transaction()`` hits librdkafka's ``_STATE`` error
because a transaction is already open: a previous checkpoint left its
transaction dangling (neither committed nor aborted).

<a id="quixstreams.internal_producer.InternalProducer"></a>

### InternalProducer

```python
class InternalProducer()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_producer.py#L67)

A producer class that is capable of serializing Rows to bytes and send them to Kafka.

The serialization is performed according to the Topic serialization settings.

**Arguments**:

- `broker_address`: Connection settings for Kafka.
Accepts string with Kafka broker host and port formatted as `<host>:<port>`,
or a ConnectionConfig object if authentication is required.
- `extra_config`: A dictionary with additional options that
will be passed to `confluent_kafka.Producer` as is.
Note: values passed as arguments override values in `extra_config`.
- `on_error`: a callback triggered when `InternalProducer.produce_row()`
or `InternalProducer.poll()` fail`, and when the broker reports a delivery
failure for a message produced via `InternalProducer.produce_row()`
(the callback then receives the `Row` of the failed message).
If producer fails and the callback returns `True`, the exception
will be logged but not propagated.
Delivery failures of messages produced via `InternalProducer.produce()`
(e.g. changelog messages) and of repartition and changelog topics
never reach the callback and are raised on the next `produce()` or
`flush()` call.
The default callback logs an exception and returns `False`.
- `flush_timeout`: The time the producer is waiting for all messages to be delivered.
- `transactional`: whether to use Kafka transactions or not.
Note this changes which underlying `Producer` class is used.

<a id="quixstreams.internal_producer.InternalProducer.produce_row"></a>

#### InternalProducer.produce\_row

```python
def produce_row(row: Row,
                topic: Topic,
                key: Optional[Any] = _KEY_UNSET,
                partition: Optional[int] = None,
                timestamp: Optional[int] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_producer.py#L114)

Serialize Row to bytes according to the Topic serialization settings

and produce it to Kafka

If this method fails, it will trigger the provided "on_error" callback.

A delivery error reported by the broker for this message after
it was enqueued also triggers the "on_error" callback with this Row,
unless the topic is a changelog or repartition topic.
If the callback returns `True`, the error is dropped; otherwise it is
raised on the next `produce()` or `flush()` call.

An error latched by an earlier message (for example a changelog
message) is raised here directly and is never passed to the callback,
because the current Row is not the one that failed.

**Arguments**:

- `row`: Row object
- `topic`: Topic object
- `key`: message key, optional
- `partition`: partition number, optional
- `timestamp`: timestamp in milliseconds, optional

<a id="quixstreams.internal_producer.InternalProducer.poll"></a>

#### InternalProducer.poll

```python
def poll(timeout: float = 0)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_producer.py#L175)

Polls the producer for events and calls `on_delivery` callbacks.

If `poll()` fails, it will trigger the provided "on_error" callback

**Arguments**:

- `timeout`: timeout in seconds

<a id="quixstreams.internal_producer.InternalProducer.raise_if_broker_unavailable"></a>

#### InternalProducer.raise\_if\_broker\_unavailable

```python
def raise_if_broker_unavailable(timeout: float)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_producer.py#L195)

Raise if all brokers have been unavailable for longer than ``timeout`` seconds.

<a id="quixstreams.internal_producer.InternalProducer.purge"></a>

#### InternalProducer.purge

```python
def purge()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_producer.py#L329)

Purge all messages currently queued or in-flight in the producer.

Used on the revoke path when a bounded flush could not confirm changelog
delivery: the still-queued changelog/output messages cannot deliver after
the partition is handed to the new owner. Already-transmitted in-flight
requests may still be appended by the broker (their acknowledgements are
only voided locally), so this reduces but does not fully eliminate zombie
writes landing behind the new owner's own writes.

Swallowing the purge-induced delivery errors is safe here: offsets were
NOT committed, so the new owner reprocesses these messages from the last
committed offset (at-least-once). The ``_PURGE`` reports are filtered by
``_on_delivery``, so a genuine delivery error recorded before the purge
still surfaces on the next checkpoint.

<a id="quixstreams.internal_producer.InternalProducer.instantiated"></a>

#### InternalProducer.instantiated

```python
@property
def instantiated() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_producer.py#L356)

Whether the underlying librdkafka producer has been created (it is
created lazily on first use). ``False`` means nothing was ever
produced, so teardown flushes can be skipped entirely.

<a id="quixstreams.internal_producer.InternalProducer.abort_transaction"></a>

#### InternalProducer.abort\_transaction

```python
def abort_transaction(timeout: Optional[float] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_producer.py#L452)

Attempt an abort if an active transaction.

Else, skip since it throws an exception if at least
one transaction was successfully completed at some point.

This avoids polluting the stack trace in the case where a transaction was
not active as expected (because of some other exception already raised)
and a cleanup abort is attempted.

NOTE: under normal circumstances a transaction will be open due to how
the Checkpoint inits another immediately after committing.

``timeout`` is the OVERALL wall-clock budget (seconds) for the whole
abort, retries included:

* A finite ``timeout`` (the revoke path, inside the rebalance callback)
  bounds both the budget AND the attempts, so it can never block past
  ``max.poll.interval.ms``.
* ``None`` (or negative) means "no deadline" -- a retriable error is
  retried indefinitely per confluent-kafka's "call abort_transaction()
  again to continue the abort" contract, waiting out a transient
  coordinator outage instead of crashing on the first timeout. Callers
  off the rebalance path pass a finite idle/shutdown budget instead of
  relying on this (see ``Checkpoint._abort_transaction_if_eos``).

On success ``_active_transaction`` is cleared; a non-retriable / fenced /
fatal error, or retriable exhaustion of a finite budget, propagates and
leaves ``_active_transaction`` ``True`` (the transaction is still open).

<a id="quixstreams.core.stream"></a>

## quixstreams.core.stream

<a id="quixstreams.core.stream.stream"></a>

## quixstreams.core.stream.stream

<a id="quixstreams.core.stream.stream.Stream"></a>

### Stream

```python
class Stream()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L43)

<a id="quixstreams.core.stream.stream.Stream.__init__"></a>

#### Stream.\_\_init\_\_

```python
def __init__(func: Optional[StreamFunction] = None,
             parents: Optional[List["Stream"]] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L44)

A base class for all streaming operations.

`Stream` is an abstraction of a function pipeline.
Each Stream has a function and an optional list of parents (None by default).
When adding new function to the stream, it creates a new `Stream` object and
sets "parent" to the previous `Stream` to maintain an order of execution.

Streams supports four types of functions:

- "Apply" - generate new values based on a previous one.
    The result of an Apply function is passed downstream to the next functions.
    If "expand=True" is passed and the function returns an `Iterable`,
    each item of it will be treated as a separate value downstream.
- "Update" - update values in-place.
    The result of an Update function is always ignored, and its input is passed
    downstream.
- "Filter" - to filter values from the Stream.
    The result of a Filter function is interpreted as boolean.
    If it's `True`, the input will be passed downstream.
    If it's `False`, the record will be filtered from the stream.
- "Transform" - to transform keys and timestamps along with the values.
    "Transform" functions may change the keys and should be used with caution.
    The result of the Transform function is passed downstream to the next
    functions.
    If "expand=True" is passed and the function returns an `Iterable`,
    each item of it will be treated as a separate value downstream.

To execute the functions on the `Stream`, call `.compose()` method, and
it will return a closure to execute all the functions accumulated in the Stream
and its parents.

**Arguments**:

- `func`: a function to be called on the stream.
It is expected to be wrapped into one of "Apply", "Filter", "Update" or
"Trasform" from `quixstreams.core.stream.functions` package.
Default - "ApplyFunction(lambda value: value)".
- `parents`: an optional list of parent `Stream`s

<a id="quixstreams.core.stream.stream.Stream.add_filter"></a>

#### Stream.add\_filter

```python
def add_filter(func: Union[FilterCallback, FilterWithMetadataCallback],
               *,
               metadata: bool = False) -> "Stream"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L117)

Add a function to filter values from the Stream.

The return value of the function will be interpreted as `bool`.
If the function returns `False`-like result, the Stream will raise `Filtered`
exception during execution.

**Arguments**:

- `func`: a function to filter values from the stream
- `metadata`: if True, the callback will receive key and timestamp along with
the value.
Default - `False`.

**Returns**:

a new `Stream` derived from the current one

<a id="quixstreams.core.stream.stream.Stream.add_apply"></a>

#### Stream.add\_apply

```python
def add_apply(func: Union[
    ApplyCallback,
    ApplyExpandedCallback,
    ApplyWithMetadataCallback,
    ApplyWithMetadataExpandedCallback,
],
              *,
              expand: bool = False,
              metadata: bool = False) -> "Stream"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L184)

Add an "apply" function to the Stream.

The function is supposed to return a new value, which will be passed
further during execution.

**Arguments**:

- `func`: a function to generate a new value
- `expand`: if True, expand the returned iterable into individual values
downstream. If returned value is not iterable, `TypeError` will be raised.
Default - `False`.
- `metadata`: if True, the callback will receive key and timestamp along with
the value.
Default - `False`.

**Returns**:

a new `Stream` derived from the current one

<a id="quixstreams.core.stream.stream.Stream.add_update"></a>

#### Stream.add\_update

```python
def add_update(func: Union[UpdateCallback, UpdateWithMetadataCallback],
               *,
               metadata: bool = False) -> "Stream"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L225)

Add an "update" function to the Stream, that will mutate the input value.

The return of this function will be ignored and its input
will be passed downstream.

**Arguments**:

- `func`: a function to mutate the value
- `metadata`: if True, the callback will receive key and timestamp along with
the value.
Default - `False`.

**Returns**:

a new Stream derived from the current one

<a id="quixstreams.core.stream.stream.Stream.add_transform"></a>

#### Stream.add\_transform

```python
def add_transform(func: Union[TransformCallback, TransformExpandedCallback],
                  *,
                  expand: bool = False) -> "Stream"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L259)

Add a "transform" function to the Stream, that will mutate the input value.

The callback must accept a value, a key, and a timestamp.
It's expected to return a new value, new key and new timestamp.

The result of the callback which will be passed downstream
during execution.

**Arguments**:

- `func`: a function to mutate the value
- `expand`: if True, expand the returned iterable into individual items
downstream. If returned value is not iterable, `TypeError` will be raised.
Default - `False`.

**Returns**:

a new Stream derived from the current one

<a id="quixstreams.core.stream.stream.Stream.merge"></a>

#### Stream.merge

```python
def merge(other: "Stream") -> "Stream"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L286)

Merge two Streams together and return a new Stream with two parents

**Arguments**:

- `other`: a `Stream` to merge with.

<a id="quixstreams.core.stream.stream.Stream.diff"></a>

#### Stream.diff

```python
def diff(other: "Stream") -> "Stream"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L307)

Takes the difference between Streams `self` and `other` based on their last

common parent, and returns a new, independent `Stream` that includes only
this difference (the start of the "diff" will have no parent).

It's impossible to calculate a diff when:
 - Streams don't have a common parent.
 - When the `self` Stream already includes all the nodes from
    the `other` Stream, and the resulting diff is empty.

**Arguments**:

- `other`: a `Stream` to take a diff from.

**Raises**:

- `ValueError`: if Streams don't have a common parent,
if the diff is empty, or pruning failed.

**Returns**:

a new independent `Stream` instance whose root begins at the diff

<a id="quixstreams.core.stream.stream.Stream.full_tree"></a>

#### Stream.full\_tree

```python
def full_tree() -> List["Stream"]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L381)

Find every related Stream in the tree across all children and parents and return
them in a topologically sorted order.

<a id="quixstreams.core.stream.stream.Stream.compose"></a>

#### Stream.compose

```python
def compose(
        allow_filters=True,
        allow_expands=True,
        allow_updates=True,
        allow_transforms=True,
        sink: Optional[VoidExecutor] = None) -> dict["Stream", VoidExecutor]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L407)

Generate an "executor" closure by mapping all relatives of this `Stream` and

composing their functions together.

The resulting "executor" can be called with a given
value, key, timestamp, and headers (i.e. a Kafka message).

By default, executor doesn't return the result of the execution.
To accumulate the results, pass the `sink` parameter.

**Arguments**:

- `allow_filters`: If False, this function will fail with `ValueError` if
the stream has filter functions in the tree. Default - True.
- `allow_updates`: If False, this function will fail with `ValueError` if
the stream has update functions in the tree. Default - True.
- `allow_expands`: If False, this function will fail with `ValueError` if
the stream has functions with "expand=True" in the tree. Default - True.
- `allow_transforms`: If False, this function will fail with `ValueError` if
the stream has transform functions in the tree. Default - True.
- `sink`: callable to accumulate the results of the execution, optional.

<a id="quixstreams.core.stream.stream.Stream.compose_returning"></a>

#### Stream.compose\_returning

```python
def compose_returning() -> ReturningExecutor
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L466)

Compose a list of functions from this `Stream` and its parents into one
big closure that always returns the transformed record.

This closure is to be used to execute the functions in the stream and to get
the result of the transformations.

Stream may only contain simple "apply" functions to be able to compose itself
into a returning function.

<a id="quixstreams.core.stream.stream.Stream.compose_single"></a>

#### Stream.compose\_single

```python
def compose_single(allow_filters=True,
                   allow_expands=True,
                   allow_updates=True,
                   allow_transforms=True,
                   sink: Optional[VoidExecutor] = None) -> VoidExecutor
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L504)

A helper function to compose a Stream with a single root.

If there's more than one root in the topology,
it will fail with the `InvalidTopology` error.

**Arguments**:

- `allow_filters`: If False, this function will fail with `ValueError` if
the stream has filter functions in the tree. Default - True.
- `allow_updates`: If False, this function will fail with `ValueError` if
the stream has update functions in the tree. Default - True.
- `allow_expands`: If False, this function will fail with `ValueError` if
the stream has functions with "expand=True" in the tree. Default - True.
- `allow_transforms`: If False, this function will fail with `ValueError` if
the stream has transform functions in the tree. Default - True.
- `sink`: callable to accumulate the results of the execution, optional.

<a id="quixstreams.core.stream.stream.Stream.root_path"></a>

#### Stream.root\_path

```python
def root_path() -> List["Stream"]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/stream.py#L545)

Start from self and collect all parents until reaching the root nodes

<a id="quixstreams.core.stream.functions.update"></a>

## quixstreams.core.stream.functions.update

<a id="quixstreams.core.stream.functions.update.UpdateFunction"></a>

### UpdateFunction

```python
class UpdateFunction(StreamFunction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/functions/update.py#L9)

Wrap a function into an "Update" function.

The provided function must accept a value, and it's expected to mutate it
or to perform some side effect.

The result of the callback is always ignored, and the original input is passed
downstream.

<a id="quixstreams.core.stream.functions.update.UpdateWithMetadataFunction"></a>

### UpdateWithMetadataFunction

```python
class UpdateWithMetadataFunction(StreamFunction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/functions/update.py#L37)

Wrap a function into an "Update" function.

The provided function must accept a value, a key, and a timestamp.
The callback is expected to mutate the value or to perform some side effect with it.

The result of the callback is always ignored, and the original input is passed
downstream.

<a id="quixstreams.core.stream.functions"></a>

## quixstreams.core.stream.functions

<a id="quixstreams.core.stream.functions.types"></a>

## quixstreams.core.stream.functions.types

<a id="quixstreams.core.stream.functions.transform"></a>

## quixstreams.core.stream.functions.transform

<a id="quixstreams.core.stream.functions.transform.TransformFunction"></a>

### TransformFunction

```python
class TransformFunction(StreamFunction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/functions/transform.py#L9)

Wrap a function into a "Transform" function.

The provided callback must accept a value, a key and a timestamp.
It's expected to return a new value, new key and new timestamp.

This function must be used with caution, because it can technically change the
key.
It's supposed to be used by the library internals and not be a part of the public
API.

The result of the callback will always be passed downstream.

<a id="quixstreams.core.stream.functions.filter"></a>

## quixstreams.core.stream.functions.filter

<a id="quixstreams.core.stream.functions.filter.FilterFunction"></a>

### FilterFunction

```python
class FilterFunction(StreamFunction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/functions/filter.py#L9)

Wraps a function into a "Filter" function.
The result of a Filter function is interpreted as boolean.
If it's `True`, the input will be return downstream.
If it's `False`, the `Filtered` exception will be raised to signal that the
value is filtered out.

<a id="quixstreams.core.stream.functions.filter.FilterWithMetadataFunction"></a>

### FilterWithMetadataFunction

```python
class FilterWithMetadataFunction(StreamFunction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/functions/filter.py#L39)

Wraps a function into a "Filter" function.

The passed callback must accept value, key, and timestamp, and it's expected to
return a boolean-like result.

If the result is `True`, the input will be passed downstream.
Otherwise, the value will be filtered out.

<a id="quixstreams.core.stream.functions.base"></a>

## quixstreams.core.stream.functions.base

<a id="quixstreams.core.stream.functions.base.StreamFunction"></a>

### StreamFunction

```python
class StreamFunction(abc.ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/functions/base.py#L11)

A base class for all the streaming operations in Quix Streams.

It provides a `get_executor` method to return a closure to be called with the input
values.

<a id="quixstreams.core.stream.functions.base.StreamFunction.get_executor"></a>

#### StreamFunction.get\_executor

```python
@abc.abstractmethod
def get_executor(*child_executors: VoidExecutor) -> VoidExecutor
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/functions/base.py#L25)

Returns a wrapper to be called on a value, key, timestamp and headers.

<a id="quixstreams.core.stream.functions.apply"></a>

## quixstreams.core.stream.functions.apply

<a id="quixstreams.core.stream.functions.apply.ApplyFunction"></a>

### ApplyFunction

```python
class ApplyFunction(StreamFunction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/functions/apply.py#L15)

Wrap a function into "Apply" function.

The provided callback is expected to return a new value based on input,
and its result will always be passed downstream.

<a id="quixstreams.core.stream.functions.apply.ApplyWithMetadataFunction"></a>

### ApplyWithMetadataFunction

```python
class ApplyWithMetadataFunction(StreamFunction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/core/stream/functions/apply.py#L72)

Wrap a function into "Apply" function.

The provided function is expected to accept value, and timestamp and return
a new value based on input,
and its result will always be passed downstream.

<a id="quixstreams.core.stream.exceptions"></a>

## quixstreams.core.stream.exceptions

<a id="quixstreams.core"></a>

## quixstreams.core

<a id="quixstreams.processing"></a>

## quixstreams.processing

<a id="quixstreams.processing.context"></a>

## quixstreams.processing.context

<a id="quixstreams.processing.context.ProcessingContext"></a>

### ProcessingContext

```python
@dataclasses.dataclass
class ProcessingContext()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/processing/context.py#L24)

A class to share processing-related objects
between `Application` and `StreamingDataFrame` instances.

<a id="quixstreams.processing.context.ProcessingContext.store_offset"></a>

#### ProcessingContext.store\_offset

```python
def store_offset(topic: str, partition: int, offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/processing/context.py#L64)

Store the offset of the processed message to the checkpoint.

**Arguments**:

- `topic`: topic name
- `partition`: partition number
- `offset`: message offset

<a id="quixstreams.processing.context.ProcessingContext.store_offset_reset"></a>

#### ProcessingContext.store\_offset\_reset

```python
def store_offset_reset(topic: str, partition: int, offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/processing/context.py#L74)

Record a recovery seek's next offset for a successful checkpoint.

This does not count as processing a message or establish a rewind offset.
The reset remains pending until state recovery and checkpointing finish.

<a id="quixstreams.processing.context.ProcessingContext.discard_offset_reset"></a>

#### ProcessingContext.discard\_offset\_reset

```python
def discard_offset_reset(topic: str, partition: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/processing/context.py#L82)

Forget a pending reset when its partition is revoked or lost.

<a id="quixstreams.processing.context.ProcessingContext.init_checkpoint"></a>

#### ProcessingContext.init\_checkpoint

```python
def init_checkpoint()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/processing/context.py#L86)

Initialize a new checkpoint

<a id="quixstreams.processing.context.ProcessingContext.commit_checkpoint"></a>

#### ProcessingContext.commit\_checkpoint

```python
def commit_checkpoint(force: bool = False, revoking: bool = False)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/processing/context.py#L105)

Attempts finalizing the current Checkpoint only if the Checkpoint is "expired",

or `force=True` is passed, otherwise do nothing.

To finalize: the Checkpoint will be committed if it has any stored offsets,
else just close it. A new Checkpoint is then created.

**Arguments**:

- `force`: if `True`, commit the Checkpoint before its expiration deadline.
- `revoking`: if `True`, commit as part of a partition revoke, enabling
"fast revoke" (skip the local state flush for changelog-backed stores).

<a id="quixstreams.sinks.core.list"></a>

## quixstreams.sinks.core.list

<a id="quixstreams.sinks.core.list.ListSink"></a>

### ListSink

```python
class ListSink(BaseSink, UserList)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/list.py#L8)

A sink that accumulates data into a list for interactive debugging/inspection.

It behaves just like a list. Messages are appended as they are handled by it.

You can optionally include the message metadata as well.

Intended for debugging with Application.run(timeout=N)

**Example**:

```
from quixstreams import Application
from quixstreams.sinks.core.list import ListSink

app = Application(broker_address="localhost:9092")
topic = app.topic("some-topic")
list_sink = ListSink()  # sink will be a list-like object
sdf = app.dataframe(topic=topic).sink(list_sink)
app.run(timeout=10)  # collect data for 10 seconds

# after running 10s
print(list_sink)    # [1, 2, 3]
list_sink[0]        # 1
```
  
  Metadata Behavior:
  When initialized with metadata=True, each record will be
  enriched with the following metadata fields as a prefix
  to the value dictionary:
  - _key: The message key
  - _timestamp: Message timestamp
  - _headers: String representation of message headers
  - _topic: Source topic name
  - _partition: Source partition number
  - _offset: Message offset in partition
  When metadata=False (default), only the message value is stored.

<a id="quixstreams.sinks.core.influxdb3"></a>

## quixstreams.sinks.core.influxdb3

<a id="quixstreams.sinks.core.influxdb3.InfluxDB3Sink"></a>

### InfluxDB3Sink

```python
class InfluxDB3Sink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/influxdb3.py#L53)

<a id="quixstreams.sinks.core.influxdb3.InfluxDB3Sink.__init__"></a>

#### InfluxDB3Sink.\_\_init\_\_

```python
def __init__(token: str,
             host: str,
             organization_id: str,
             database: str,
             measurement: MeasurementSetter,
             fields_keys: FieldsSetter = (),
             tags_keys: TagsSetter = (),
             time_setter: Optional[TimeSetter] = None,
             time_precision: TimePrecision = "ms",
             allow_missing_fields: bool = False,
             include_metadata_tags: bool = False,
             convert_ints_to_floats: bool = False,
             batch_size: int = 1000,
             enable_gzip: bool = True,
             request_timeout_ms: int = 10_000,
             debug: bool = False,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None,
             raise_on_retention_violation: bool = False,
             verify_ssl: bool = True)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/influxdb3.py#L61)

A connector to sink processed data to InfluxDB v3.

It batches the processed records in memory per topic partition, converts
them to the InfluxDB format, and flushes them to InfluxDB at the checkpoint.

The InfluxDB sink transparently handles backpressure if the destination instance
cannot accept more data at the moment
(e.g., when InfluxDB returns an HTTP 429 error with the "retry_after" header set).
When this happens, the sink will notify the Application to pause consuming
from the backpressured topic partition until the "retry_after" timeout elapses.

>***NOTE***: InfluxDB3Sink can accept only dictionaries.
> If the record values are not dicts, you need to convert them to dicts before
> sinking.

**Arguments**:

- `token`: InfluxDB access token
- `host`: InfluxDB host in format "https://<host>"
- `organization_id`: InfluxDB organization_id
- `database`: database name
- `measurement`: measurement name as a string.
Also accepts a single-argument callable that receives the current message
data as a dict and returns a string.
- `fields_keys`: an iterable (list) of strings used as InfluxDB "fields".
Also accepts a single-argument callable that receives the current message
data as a dict and returns an iterable of strings.
- If present, it must not overlap with "tags_keys".
- If empty, the whole record value will be used.
>***NOTE*** The fields' values can only be strings, floats, integers, or booleans.
Default - `()`.
- `tags_keys`: an iterable (list) of strings used as InfluxDB "tags".
Also accepts a single-argument callable that receives the current message
data as a dict and returns an iterable of strings.
- If present, it must not overlap with "fields_keys".
- Given keys are popped from the value dictionary since the same key
cannot be both a tag and field.
- If empty, no tags will be sent.
>***NOTE***: InfluxDB client always converts tag values to strings.
Default - `()`.
- `time_setter`: an optional column name to use as "time" for InfluxDB.
Also accepts a callable which receives the current message data and
returns either the desired time or `None` (use default).
The time can be an `int`, `string` (RFC3339 format), or `datetime`.
The time must match the `time_precision` argument if not a `datetime` object, else raises.
By default, a record's kafka timestamp with "ms" time precision is used.
- `time_precision`: a time precision to use when writing to InfluxDB.
Possible values: "ms", "ns", "us", "s".
Default - `"ms"`.
- `allow_missing_fields`: if `True`, skip the missing fields keys, else raise `KeyError`.
Default - `False`
- `include_metadata_tags`: if True, includes record's key, topic,
and partition as tags.
Default - `False`.
- `convert_ints_to_floats`: if True, converts all integer values to floats.
Default - `False`.
- `batch_size`: how many records to write to InfluxDB in one request.
Note that it only affects the size of one write request, and not the number
of records flushed on each checkpoint.
Default - `1000`.
- `enable_gzip`: if True, enables gzip compression for writes.
Default - `True`.
- `request_timeout_ms`: an HTTP request timeout in milliseconds.
Default - `10000`.
- `debug`: if True, print debug logs from InfluxDB client.
Default - `False`.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.
- `raise_on_retention_violation`: if True, raises an exception when InfluxDB
rejects points due to retention policy violations, stopping the pipeline.
If False (default), logs a warning and continues processing.
Keeping this False (default) is recommended for production to handle old
data gracefully without blocking the pipeline.
Default - `False`.
- `verify_ssl`: if True, verifies SSL certificates when connecting to InfluxDB.
Set this to false to skip verifying SSL certificate when calling APIs, useful for environments using self-signed certificates.
Default - `True`.

<a id="quixstreams.sinks.core._quix_ts_datalake_catalog_client"></a>

## quixstreams.sinks.core.\_quix\_ts\_datalake\_catalog\_client

Quix TS DataLake Catalog Client

Simple HTTP client for REST Catalog API interactions.

<a id="quixstreams.sinks.core._quix_ts_datalake_catalog_client.QuixTSDataLakeCatalogClient"></a>

### QuixTSDataLakeCatalogClient

```python
class QuixTSDataLakeCatalogClient()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_quix_ts_datalake_catalog_client.py#L12)

Simple HTTP client for REST Catalog API interactions.

<a id="quixstreams.sinks.core._quix_ts_datalake_catalog_client.QuixTSDataLakeCatalogClient.__init__"></a>

#### QuixTSDataLakeCatalogClient.\_\_init\_\_

```python
def __init__(base_url: str, auth_token: Optional[str] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_quix_ts_datalake_catalog_client.py#L15)

Initialize the catalog client.

**Arguments**:

- `base_url`: Base URL of the REST Catalog API
- `auth_token`: Optional authentication token for API requests

<a id="quixstreams.sinks.core._quix_ts_datalake_catalog_client.QuixTSDataLakeCatalogClient.get"></a>

#### QuixTSDataLakeCatalogClient.get

```python
def get(path: str, timeout: int = 30) -> requests.Response
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_quix_ts_datalake_catalog_client.py#L30)

Make a GET request to the catalog API.

**Arguments**:

- `path`: API endpoint path (will be appended to base_url)
- `timeout`: Request timeout in seconds

**Returns**:

Response object from requests library

<a id="quixstreams.sinks.core._quix_ts_datalake_catalog_client.QuixTSDataLakeCatalogClient.post"></a>

#### QuixTSDataLakeCatalogClient.post

```python
def post(path: str,
         json: Optional[dict] = None,
         timeout: int = 30) -> requests.Response
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_quix_ts_datalake_catalog_client.py#L41)

Make a POST request to the catalog API.

**Arguments**:

- `path`: API endpoint path (will be appended to base_url)
- `json`: JSON payload to send in request body
- `timeout`: Request timeout in seconds

**Returns**:

Response object from requests library

<a id="quixstreams.sinks.core._quix_ts_datalake_catalog_client.QuixTSDataLakeCatalogClient.put"></a>

#### QuixTSDataLakeCatalogClient.put

```python
def put(path: str,
        json: Optional[dict] = None,
        timeout: int = 30) -> requests.Response
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_quix_ts_datalake_catalog_client.py#L55)

Make a PUT request to the catalog API.

**Arguments**:

- `path`: API endpoint path (will be appended to base_url)
- `json`: JSON payload to send in request body
- `timeout`: Request timeout in seconds

**Returns**:

Response object from requests library

<a id="quixstreams.sinks.core._quix_ts_datalake_catalog_client.QuixTSDataLakeCatalogClient.patch"></a>

#### QuixTSDataLakeCatalogClient.patch

```python
def patch(path: str,
          json: Optional[dict] = None,
          timeout: int = 30) -> requests.Response
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_quix_ts_datalake_catalog_client.py#L69)

Make a PATCH request to the catalog API.

**Arguments**:

- `path`: API endpoint path (will be appended to base_url)
- `json`: JSON payload to send in request body
- `timeout`: Request timeout in seconds

**Returns**:

Response object from requests library

<a id="quixstreams.sinks.core"></a>

## quixstreams.sinks.core

<a id="quixstreams.sinks.core._blob_storage_client"></a>

## quixstreams.sinks.core.\_blob\_storage\_client

Blob Storage Client

Unified blob storage client that abstracts away provider-specific implementations.
Uses quixportal for flexible blob storage access (Azure, AWS S3, GCP, MinIO, local).

<a id="quixstreams.sinks.core._blob_storage_client.get_bucket_name"></a>

#### get\_bucket\_name

```python
def get_bucket_name() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L26)

Extract the bucket/container name from the quixportal configuration.

This reads the Quix__BlobStorage__Connection__Json environment variable
and extracts the bucket name based on the provider type.

**Raises**:

- `ValueError`: If configuration is missing or bucket name cannot be determined

**Returns**:

The bucket name for S3/MinIO or container name for Azure

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient"></a>

### BlobStorageClient

```python
class BlobStorageClient()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L64)

Unified blob storage client that abstracts away provider-specific implementations.
Uses quixportal for flexible blob storage access.

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.__init__"></a>

#### BlobStorageClient.\_\_init\_\_

```python
def __init__(base_path: str = "", max_workers: int = 10)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L70)

Initialize blob storage client via quixportal.

**Arguments**:

- `base_path`: Optional base path prefix for all operations.
If empty, filesystem is used without DirFileSystem wrapper.
- `max_workers`: Maximum number of concurrent upload workers.

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.list_objects"></a>

#### BlobStorageClient.list\_objects

```python
def list_objects(prefix: str, max_keys: int = 100) -> List[Dict[str, Any]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L96)

List objects in blob storage with a given prefix.

**Arguments**:

- `prefix`: Object prefix/path
- `max_keys`: Maximum number of objects to return

**Returns**:

List of dicts with 'Key' and 'Size' keys

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.put_object"></a>

#### BlobStorageClient.put\_object

```python
def put_object(key: str, body: bytes) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L140)

Put/upload data to blob storage.

**Arguments**:

- `key`: Object key/path
- `body`: Object data as bytes

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.put_object_async"></a>

#### BlobStorageClient.put\_object\_async

```python
def put_object_async(
        key: str,
        body: bytes,
        callback: Optional[Callable] = None) -> concurrent.futures.Future
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L155)

Asynchronously put/upload data to blob storage.

**Arguments**:

- `key`: Object key/path
- `body`: Object data as bytes
- `callback`: Optional callback function to call on completion

**Returns**:

Future object that can be used to wait for completion

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.head_object"></a>

#### BlobStorageClient.head\_object

```python
def head_object(key: str) -> Optional[Dict[str, Any]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L176)

Get metadata about an object without reading its contents.

**Arguments**:

- `key`: Object key

**Returns**:

Dict with 'Key' and 'Size' keys, or None if object doesn't exist

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.exists"></a>

#### BlobStorageClient.exists

```python
def exists(key: str) -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L188)

Check if an object exists in blob storage.

**Arguments**:

- `key`: Object key

**Returns**:

True if object exists, False otherwise

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.delete_object"></a>

#### BlobStorageClient.delete\_object

```python
def delete_object(key: str) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L197)

Delete a single object from blob storage.

**Arguments**:

- `key`: Object key

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.delete_objects"></a>

#### BlobStorageClient.delete\_objects

```python
def delete_objects(keys: List[str]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L210)

Delete multiple objects from blob storage.

**Arguments**:

- `keys`: List of object keys to delete

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.get_object"></a>

#### BlobStorageClient.get\_object

```python
def get_object(key: str) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L219)

Get/download data from blob storage.

**Arguments**:

- `key`: Object key

**Returns**:

Object data as bytes

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.ensure_path_exists"></a>

#### BlobStorageClient.ensure\_path\_exists

```python
def ensure_path_exists(auto_create: bool = True) -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L233)

Ensure the base path/bucket is accessible, optionally creating it.

**Arguments**:

- `auto_create`: If True, attempt to create the path if it doesn't exist

**Raises**:

- `None`: If storage is inaccessible and cannot be created

**Returns**:

True if path exists or was created successfully

<a id="quixstreams.sinks.core._blob_storage_client.BlobStorageClient.shutdown"></a>

#### BlobStorageClient.shutdown

```python
def shutdown()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/_blob_storage_client.py#L255)

Shutdown the thread pool executor.

<a id="quixstreams.sinks.core.stream_timeout_tracker"></a>

## quixstreams.sinks.core.stream\_timeout\_tracker

Stream-timeout tracker for sinks.

Provides ``StreamTimeoutTracker`` — a sink-agnostic, per-key silence
detector that fires a user callback when a tracked "stream" (typically a
Kafka message key) has been silent past a configurable threshold.

The tracker owns all state and threading for the feature; host sinks
compose it via four one-liners (``touch`` on add, ``check_now`` on
flush, ``start`` on setup, ``stop`` on cleanup). See spec v6 of the
Quix Lake sink timeout feature for the behavioural contract that this
module implements verbatim.

This module intentionally has **zero imports** from any specific sink,
from ``quixstreams.sinks.core``, or from any Quix-platform-specific
type. Only the standard library is used so any sink (core, community,
or third-party) can drop it in.

<a id="quixstreams.sinks.core.stream_timeout_tracker.StreamTimeoutTracker"></a>

### StreamTimeoutTracker

```python
class StreamTimeoutTracker()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/stream_timeout_tracker.py#L26)

Per-key silence detector, extracted from ``QuixTSDataLakeSink``.

One "stream" = one key. Callers invoke :meth:`touch` every time a
record arrives for a key; the tracker records the last-seen wall
clock time and fires the configured callback exactly once per
silence period per key. On fire the key is evicted — a later
:meth:`touch` for the same key resurrects it as a fresh stream
eligible to fire again.

Keys are stored and surfaced **as-is** (raw pass-through). Any
hashable value is accepted: ``str``, ``bytes``, ``int``, etc. The
callback receives the exact object that was passed to
:meth:`touch`. ``None`` keys are silently skipped.

The tracker exposes a property :attr:`enabled`. When ``False``,
every public method is a no-op and no per-key dict is allocated.

Two code paths drive checks:

- :meth:`check_now`, called synchronously by the host sink at the
  end of each flush.
- A background daemon thread started by :meth:`start` that runs
  :meth:`check_now` on a periodic cadence. The thread
  **self-terminates** after ``idle_exit_cycles`` consecutive empty
  cycles and is **respawned** by the next :meth:`touch` that
  records a new stamp. This keeps the sink idle-zero-overhead
  when no keys are tracked.

Concurrency: :meth:`touch` and :meth:`check_now` can run on
different threads. A single ``threading.Lock`` guards the per-key
dict and timer-thread reference. Critical sections are tiny; user
callbacks are invoked **outside** the lock so a blocking callback
cannot stall :meth:`touch`.

<a id="quixstreams.sinks.core.stream_timeout_tracker.StreamTimeoutTracker.__init__"></a>

#### StreamTimeoutTracker.\_\_init\_\_

```python
def __init__(stream_timeout_ms: Optional[int],
             on_stream_timeout: Optional[Callable[[Any], None]],
             *,
             check_interval_ms: Optional[int] = None,
             idle_exit_cycles: int = 3,
             thread_name: str = "StreamTimeoutTracker-check",
             logger: Optional[logging.Logger] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/stream_timeout_tracker.py#L62)

Construct the tracker.

**Arguments**:

- `stream_timeout_ms`: Positive ``int`` (milliseconds) to
enable; ``None`` to disable. ``bool`` is rejected
explicitly. Non-positive values raise ``ValueError`` when
paired with a callable callback.
- `on_stream_timeout`: Callable ``(stream_key: Any) -> None``
to enable; ``None`` to disable. Mismatched pair (exactly
one ``None``) raises ``ValueError``. The callback receives
the raw key object that was passed to :meth:`touch`.
- `check_interval_ms`: Kw-only. Override the periodic
cadence. Positive ``int`` wins; anything else falls back
to ``max(100, min(1000, stream_timeout_ms // 5))``.
- `idle_exit_cycles`: Kw-only. Consecutive empty-tracker
cycles before the timer thread self-terminates.
- `thread_name`: Kw-only. Name for the daemon thread.
- `logger`: Kw-only. Logger to emit INFO/WARNING/EXCEPTION
lines on. Defaults to this module's logger.

<a id="quixstreams.sinks.core.stream_timeout_tracker.StreamTimeoutTracker.enabled"></a>

#### StreamTimeoutTracker.enabled

```python
@property
def enabled() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/stream_timeout_tracker.py#L174)

``True`` iff the feature is active (both params valid).

<a id="quixstreams.sinks.core.stream_timeout_tracker.StreamTimeoutTracker.touch"></a>

#### StreamTimeoutTracker.touch

```python
def touch(stream_key: Any,
          *,
          now_ms: Optional[int] = None,
          **log_context: Any) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/stream_timeout_tracker.py#L178)

Refresh the last-seen timestamp for ``stream_key``.

The key is stored as-is (raw pass-through); any hashable value
works (``str``, ``bytes``, ``int``, etc.). ``None`` keys are
silently skipped.

Callers may pass ``topic``/``partition``/``offset`` (or any
other context) as keyword arguments; these are accepted for
call-site compatibility with earlier versions of the tracker
and are currently unused. The tracker remains sink-agnostic —
it treats the context as opaque kwargs.

**Arguments**:

- `stream_key`: The raw key from the record. Must be
hashable if not ``None``.
- `now_ms`: Kw-only. Explicit timestamp in milliseconds;
defaults to :meth:`_now_ms`.
- `log_context`: Kw-only. Reserved for future per-record
log enrichment; currently ignored.

<a id="quixstreams.sinks.core.stream_timeout_tracker.StreamTimeoutTracker.check_now"></a>

#### StreamTimeoutTracker.check\_now

```python
def check_now(*, now_ms: Optional[int] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/stream_timeout_tracker.py#L213)

Run one pass of the silence check.

Fires and evicts keys whose silence >= threshold; silently
drops keys whose silence >= ``3 * stream_timeout_ms`` (TTL
safety sweep). Callbacks run outside the tracker lock; a
callback that raises leaves its key in the tracker for retry
on the next cycle.

<a id="quixstreams.sinks.core.stream_timeout_tracker.StreamTimeoutTracker.start"></a>

#### StreamTimeoutTracker.start

```python
def start() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/stream_timeout_tracker.py#L269)

Start the background daemon check thread.

Idempotent. No-op when :attr:`enabled` is ``False``. Hosts
call this from ``setup()`` **after** their own resources are
healthy, so a setup failure tears down cleanly without
leaving an orphan timer thread running.

<a id="quixstreams.sinks.core.stream_timeout_tracker.StreamTimeoutTracker.stop"></a>

#### StreamTimeoutTracker.stop

```python
def stop() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/stream_timeout_tracker.py#L298)

Signal the background thread to exit. Idempotent. No-op when
:attr:`enabled` is ``False``.

<a id="quixstreams.sinks.core.csv"></a>

## quixstreams.sinks.core.csv

<a id="quixstreams.sinks.core.csv.CSVSink"></a>

### CSVSink

```python
class CSVSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/csv.py#L9)

<a id="quixstreams.sinks.core.csv.CSVSink.__init__"></a>

#### CSVSink.\_\_init\_\_

```python
def __init__(path: str,
             dialect: str = "excel",
             key_serializer: Callable[[Any], str] = str,
             value_serializer: Callable[[Any], str] = json.dumps)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/csv.py#L10)

A base CSV sink that writes data from all assigned partitions to a single file.

It's best to be used for local debugging.

Newlines in serialized fields and the dialect's record terminator are
written without platform newline translation.

Column format:
    (key, value, timestamp, topic, partition, offset)

**Arguments**:

- `path`: a path to CSV file
- `dialect`: a CSV dialect to use. It affects quoting and delimiters.
See the ["csv" module docs](https://docs.python.org/3/library/csv.html#csv-fmt-params) for more info.
Default - `"excel"`.
- `key_serializer`: a callable to convert keys to strings.
Default - `str`.
- `value_serializer`: a callable to convert values to strings.
Default - `json.dumps`.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink"></a>

## quixstreams.sinks.core.quix\_ts\_datalake\_sink

Quix Lake Blob Storage Sink

This module provides a sink that writes Kafka batches to blob storage as
Hive-partitioned Parquet files, with optional REST Catalog integration.

Uses quixportal for unified blob storage access (Azure, AWS S3, GCP, MinIO, local).

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.CatalogRegistrationError"></a>

### CatalogRegistrationError

```python
class CatalogRegistrationError(RuntimeError)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L47)

The catalog did not register files that are already in storage.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.silence_chatty_loggers"></a>

#### silence\_chatty\_loggers

```python
def silence_chatty_loggers() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L94)

Mute per-request HTTP logging from the cloud-storage SDKs used by
this sink (Azure SDK + adlfs, botocore/boto3 + s3transfer).

Safe to call from application code at any point. Levels are raised to
WARNING, so anything actually noteworthy (auth failures, retries,
throttling, server errors) still propagates. Call after configuring
your own logging (e.g. after instantiating quixstreams.Application)
so the framework's logging setup does not reset these levels.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.QuixTSDataLakeSink"></a>

### QuixTSDataLakeSink

```python
class QuixTSDataLakeSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L108)

Writes Kafka batches directly to blob storage as Hive-partitioned Parquet files,

then optionally registers the table using the REST Catalog.

It batches the processed records in memory per topic partition, converts
them to Parquet format with Hive-style partitioning, and flushes them to
blob storage at the checkpoint.

>***NOTE***: QuixTSDataLakeSink can accept only dictionaries.
> If the record values are not dicts, you need to convert them to dicts before
> sinking.

**Arguments**:

- `s3_prefix`: Path prefix for data files (e.g., "data-lake/time-series")
- `table_name`: Table name for registration
- `workspace_id`: Workspace ID for workspace-scoped storage paths
(auto-injected by platform)
- `hive_columns`: List of columns to use for Hive partitioning. Include
'year', 'month', 'day', 'hour' to extract these from timestamp_column.
Prefix an entry with ``~`` to make it a VIRTUAL partition: it appears in
the partition tree and is filterable, but is NOT written as a physical
``key=value/`` folder and does not split files (a file keeps every value
of it). E.g. ``["year", "month", "~driver"]`` folders by year/month and
exposes ``driver`` as a virtual level. Virtual columns stay in the
parquet data so queries can still filter rows by them.
- `timestamp_column`: Column containing timestamp to extract time partitions from
- `sort_column`: Optional column recorded on the table (properties.sort_column)
that compaction orders files by, so ORDER BY / time-range queries can skip
files and stream. When None, the lakehouse falls back to timestamp_column.
- `catalog_url`: Optional REST Catalog URL for table registration
- `catalog_auth_token`: If using REST Catalog, the respective auth token for it
- `query_api_url`: Optional lake query API URL. When set, every successful
manifest registration is followed by a ``files-added`` notification to
``{query_api_url}/tables/{table_name}/files-added`` so the API can push
the new files to its subscribers. A failed notification is logged as a
WARNING and never fails the flush.
- `query_api_auth_token`: Bearer token for the query API notification
(the platform injects ``Quix__Lakehouse__Query__AuthToken``; pass it here)
- `auto_discover`: Whether to auto-register table on first write
- `namespace`: Catalog namespace (default: "default")
- `auto_create_bucket`: If True, attempt to create bucket/path in storage if missing
- `max_workers`: Maximum number of parallel upload threads (default: 10)
- `row_group_rows`: Maximum rows per Parquet ROW GROUP in the files this
sink writes (default 1,000,000, the same as the lakehouse compaction's
``COMPACTION_ROW_GROUP_ROWS``). A reader pays about one storage range
request per row group, so many small groups make every query slow on a
high-latency storage path, while one huge group forfeits intra-file
skipping and inflates reader memory. A flush smaller than this is, as
always, a single row group.
- `stats_columns`: Optional list of column names to compute per-file
min/max statistics ("zone maps") for. These are sent to the REST
Catalog with each file and let the query layer skip files whose value
range cannot satisfy a WHERE/ORDER BY on the column. ``None`` (default)
computes stats for every numeric and timestamp column in each written
file (cheap — the batch is already in memory). Pass an explicit list to
restrict the set and bound catalog storage on very wide tables.
- `stream_timeout_ms`: Optional **per-key** silence threshold in
milliseconds. Paired with ``on_stream_timeout``; both must be
provided to enable the feature. See
:class:`quixstreams.sinks.core.stream_timeout_tracker.StreamTimeoutTracker`
for the full behavioural contract (per-key tracking, fire-and-evict
semantics, re-arm on next record, 3x TTL safety sweep,
background check cadence, and zero-overhead disabled path).
- `on_stream_timeout`: Optional callback
``Callable[[str], None]`` invoked once per silence period per
Kafka message key. See ``stream_timeout_ms`` above.
- `silence_azure_http_logs`: If True (default), raise the log levels of
the Azure SDK / adlfs / botocore HTTP-logging loggers to WARNING during
setup(). These libraries log one INFO record per HTTP round-trip with
the full URL and headers, which buries the sink's own logs under
hundreds of lines per minute of partition probing. Set to False to
keep the verbose request/response logs (useful for low-level SDK
debugging).
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.QuixTSDataLakeSink.s3_bucket"></a>

#### QuixTSDataLakeSink.s3\_bucket

```python
@property
def s3_bucket() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L337)

Get the S3 bucket name (extracted from quixportal config).

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.QuixTSDataLakeSink.add"></a>

#### QuixTSDataLakeSink.add

```python
def add(value: Any, key: Any, timestamp: int, headers: Any, topic: str,
        partition: int, offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L357)

Accumulate the record, then refresh the per-key last-seen
stamp via the tracker.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.QuixTSDataLakeSink.flush"></a>

#### QuixTSDataLakeSink.flush

```python
def flush()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L373)

Flush the parent batch, then run a timeout check.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.QuixTSDataLakeSink.on_paused"></a>

#### QuixTSDataLakeSink.on\_paused

```python
def on_paused()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L378)

Inherit parent ``on_paused()`` — do **not** touch tracker state.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.QuixTSDataLakeSink.setup"></a>

#### QuixTSDataLakeSink.setup

```python
def setup()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L383)

Initialize blob storage client and test connection.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.QuixTSDataLakeSink.table_location"></a>

#### QuixTSDataLakeSink.table\_location

```python
@property
def table_location() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L439)

The table's folder as a full blob URI — what the catalog records as
the table ``location``, and what every file path registered in the
manifest is prefixed with.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.QuixTSDataLakeSink.write"></a>

#### QuixTSDataLakeSink.write

```python
def write(batch: SinkBatch)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L623)

Write batch directly to blob storage.

<a id="quixstreams.sinks.core.quix_ts_datalake_sink.QuixTSDataLakeSink.cleanup"></a>

#### QuixTSDataLakeSink.cleanup

```python
def cleanup()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/core/quix_ts_datalake_sink.py#L1688)

Cleanup resources when sink is stopped.

<a id="quixstreams.sinks"></a>

## quixstreams.sinks

<a id="quixstreams.sinks.community.postgresql"></a>

## quixstreams.sinks.community.postgresql

<a id="quixstreams.sinks.community.postgresql.PostgreSQLSink"></a>

### PostgreSQLSink

```python
class PostgreSQLSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/postgresql.py#L68)

<a id="quixstreams.sinks.community.postgresql.PostgreSQLSink.__init__"></a>

#### PostgreSQLSink.\_\_init\_\_

```python
def __init__(host: str,
             port: int,
             dbname: str,
             user: str,
             password: str,
             table_name: TableName,
             schema_name: str = "public",
             schema_auto_update: bool = True,
             connection_timeout_seconds: int = 30,
             statement_timeout_seconds: int = 30,
             primary_key_columns: PrimaryKeyColumns = (),
             upsert_on_primary_key: bool = False,
             on_conflict_do_nothing: bool = False,
             include_metadata: bool = True,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None,
             **kwargs)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/postgresql.py#L69)

A connector to sink topic data to PostgreSQL.

**Arguments**:

- `host`: PostgreSQL server address.
- `port`: PostgreSQL server port.
- `dbname`: PostgreSQL database name.
- `user`: Database username.
- `password`: Database user password.
- `table_name`: PostgreSQL table name as either a string or a callable which
receives a SinkItem and returns a string.
- `schema_name`: The schema name. Schemas are a way of organizing tables and
not related to the table data, referenced as `<schema_name>.<table_name>`.
PostrgeSQL uses "public" by default under the hood.
- `schema_auto_update`: Automatically update the schema when new columns are detected.
- `connection_timeout_seconds`: Timeout for connection.
- `statement_timeout_seconds`: Timeout for DDL operations such as table
creation or schema updates.
- `primary_key_columns`: An optional single (string) or list of primary key
column(s); len>1 is a composite key, a non-empty str or len==1 is a primary
key, and len<1 or empty string means no primary key.
Can instead provide a callable, which uses the message value as input and
returns a string or list of strings.
Often paired with `upsert_on_primary_key=True`.
It must include all currently defined primary key columns on a given table.
- `upsert_on_primary_key`: Upsert based on the given `primary_key_columns`.
If False, every message is treated as an independent entry, and any
primary key collisions will consequently raise an exception.
- `on_conflict_do_nothing`: If True, duplicate rows are silently ignored
using `ON CONFLICT DO NOTHING`. Cannot be used together with
`upsert_on_primary_key=True`.
- `include_metadata`: If True (default), includes ``__key`` and ``timestamp``
columns for every row written to PostgreSQL. Set to False to omit them.
Defaults to True for backward compatibility.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.
- `kwargs`: Additional parameters for `psycopg2.connect`.

<a id="quixstreams.sinks.community.elasticsearch"></a>

## quixstreams.sinks.community.elasticsearch

<a id="quixstreams.sinks.community.elasticsearch.ElasticsearchSink"></a>

### ElasticsearchSink

```python
class ElasticsearchSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/elasticsearch.py#L38)

Pushes data to an ElasticSearch index.

By default, uses the kafka message key as the document ID, and dynamically generates
the field types.

You can pass your own type mapping or document ID setter for custom behavior.

<a id="quixstreams.sinks.community.elasticsearch.ElasticsearchSink.__init__"></a>

#### ElasticsearchSink.\_\_init\_\_

```python
def __init__(url: str,
             index: str,
             mapping: Optional[dict] = None,
             document_id_setter: Optional[Callable[
                 [SinkItem], Optional[str]]] = _default_document_id_setter,
             batch_size: int = 500,
             max_bulk_retries: int = 3,
             ignore_bulk_upload_errors: bool = False,
             add_message_metadata: bool = False,
             add_topic_metadata: bool = False,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None,
             **kwargs)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/elasticsearch.py#L48)

**Arguments**:

- `url`: the ElasticSearch host url
- `index`: the ElasticSearch index name
- `mapping`: a custom mapping; the default dynamically maps all field types
- `document_id_setter`: how to select the document id; the default is the Kafka message key
- `batch_size`: how large each chunk size is with bulk
- `max_bulk_retries`: number of retry attempts for each bulk batch
- `ignore_bulk_upload_errors`: ignore any errors that occur when attempting an upload
- `add_message_metadata`: add key, timestamp, and headers as `__{field}`
- `add_topic_metadata`: add topic, partition, and offset as `__{field}`
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.
- `kwargs`: additional kwargs that are passed to the ElasticSearch client

<a id="quixstreams.sinks.community.file.formats.parquet"></a>

## quixstreams.sinks.community.file.formats.parquet

<a id="quixstreams.sinks.community.file.formats.parquet.ParquetFormat"></a>

### ParquetFormat

```python
class ParquetFormat(Format)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/parquet.py#L13)

Serializes batches of messages into Parquet format.

This class provides functionality to serialize a `SinkBatch` into bytes
in Parquet format using PyArrow. It allows setting the file extension
and compression algorithm used for the Parquet files.

This format does not support appending to existing files.

<a id="quixstreams.sinks.community.file.formats.parquet.ParquetFormat.__init__"></a>

#### ParquetFormat.\_\_init\_\_

```python
def __init__(file_extension: str = ".parquet",
             compression: Compression = "snappy") -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/parquet.py#L26)

Initializes the ParquetFormat.

**Arguments**:

- `file_extension`: The file extension to use for output files.
Defaults to ".parquet".
- `compression`: The compression algorithm to use for Parquet files.
Allowed values are "none", "snappy", "gzip", "brotli", "lz4",
or "zstd". Defaults to "snappy".

<a id="quixstreams.sinks.community.file.formats.parquet.ParquetFormat.file_extension"></a>

#### ParquetFormat.file\_extension

```python
@property
def file_extension() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/parquet.py#L63)

Returns the file extension used for output files.

**Returns**:

The file extension as a string.

<a id="quixstreams.sinks.community.file.formats.parquet.ParquetFormat.serialize"></a>

#### ParquetFormat.serialize

```python
def serialize(batch: SinkBatch) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/parquet.py#L71)

Serializes a `SinkBatch` into bytes in Parquet format.

Each item in the batch is converted into a dictionary with "_timestamp",
"_key", and the keys from the message value. If the message key is in
bytes, it is decoded to a string. Other keys are converted to strings.

Missing fields in messages are filled with `None` to ensure all rows
have the same columns.

**Arguments**:

- `batch`: The `SinkBatch` to serialize.

**Returns**:

The serialized batch as bytes in Parquet format.

<a id="quixstreams.sinks.community.file.formats"></a>

## quixstreams.sinks.community.file.formats

<a id="quixstreams.sinks.community.file.formats.InvalidFormatError"></a>

### InvalidFormatError

```python
class InvalidFormatError(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/__init__.py#L17)

Raised when the format is specified incorrectly.

<a id="quixstreams.sinks.community.file.formats.resolve_format"></a>

#### resolve\_format

```python
def resolve_format(format: Union[FormatName, Format]) -> Format
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/__init__.py#L23)

Resolves the format into a `Format` instance.

**Arguments**:

- `format`: The format to resolve, either a format name ("json",
"parquet") or a `Format` instance.

**Raises**:

- `InvalidFormatError`: If the format name is invalid.

**Returns**:

An instance of `Format` corresponding to the specified format.

<a id="quixstreams.sinks.community.file.formats.json"></a>

## quixstreams.sinks.community.file.formats.json

<a id="quixstreams.sinks.community.file.formats.json.JSONFormat"></a>

### JSONFormat

```python
class JSONFormat(Format)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/json.py#L14)

Serializes batches of messages into JSON Lines format with optional gzip
compression.

This class provides functionality to serialize a `SinkBatch` into bytes
in JSON Lines format. It supports optional gzip compression and allows
for custom JSON serialization through the `dumps` parameter.

This format supports appending to existing files.

<a id="quixstreams.sinks.community.file.formats.json.JSONFormat.__init__"></a>

#### JSONFormat.\_\_init\_\_

```python
def __init__(file_extension: str = ".jsonl",
             compress: bool = False,
             dumps: Optional[Callable[[Any], str]] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/json.py#L28)

Initializes the JSONFormat.

**Arguments**:

- `file_extension`: The file extension to use for output files.
Defaults to ".jsonl".
- `compress`: If `True`, compresses the output using gzip and
appends ".gz" to the file extension. Defaults to `False`.
- `dumps`: A custom function to serialize objects to JSON-formatted
strings. If provided, the `compact` option is ignored.

<a id="quixstreams.sinks.community.file.formats.json.JSONFormat.file_extension"></a>

#### JSONFormat.file\_extension

```python
@property
def file_extension() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/json.py#L57)

Returns the file extension used for output files.

**Returns**:

The file extension as a string.

<a id="quixstreams.sinks.community.file.formats.json.JSONFormat.serialize"></a>

#### JSONFormat.serialize

```python
def serialize(batch: SinkBatch) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/json.py#L65)

Serializes a `SinkBatch` into bytes in JSON Lines format.

Each item in the batch is converted into a JSON object with
"_timestamp", "_key", and "_value" fields. If the message key is
in bytes, it is decoded to a string. Other keys are converted to strings.

**Arguments**:

- `batch`: The `SinkBatch` to serialize.

**Returns**:

The serialized batch in JSON Lines format, optionally
compressed with gzip.

<a id="quixstreams.sinks.community.file.formats.base"></a>

## quixstreams.sinks.community.file.formats.base

<a id="quixstreams.sinks.community.file.formats.base.Format"></a>

### Format

```python
class Format(ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/base.py#L8)

Base class for formatting batches in file sinks.

This abstract base class defines the interface for batch formatting
in file sinks. Subclasses should implement the `file_extension`
property and the `serialize` method to define how batches are
formatted and saved.

<a id="quixstreams.sinks.community.file.formats.base.Format.file_extension"></a>

#### Format.file\_extension

```python
@property
@abstractmethod
def file_extension() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/base.py#L20)

Returns the file extension used for output files.

**Returns**:

The file extension as a string.

<a id="quixstreams.sinks.community.file.formats.base.Format.supports_append"></a>

#### Format.supports\_append

```python
@property
@abstractmethod
def supports_append() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/base.py#L30)

Indicates if the format supports appending data to an existing file.

**Returns**:

True if appending is supported, otherwise False.

<a id="quixstreams.sinks.community.file.formats.base.Format.serialize"></a>

#### Format.serialize

```python
@abstractmethod
def serialize(batch: SinkBatch) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/formats/base.py#L39)

Serializes a batch of messages into bytes.

**Arguments**:

- `batch`: The batch of messages to serialize.

**Returns**:

The serialized batch as bytes.

<a id="quixstreams.sinks.community.file.local"></a>

## quixstreams.sinks.community.file.local

<a id="quixstreams.sinks.community.file.local.AppendNotSupported"></a>

### AppendNotSupported

```python
class AppendNotSupported(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/local.py#L15)

Raised when append=True but specified format does not support it

<a id="quixstreams.sinks.community.file.local.LocalFileSink"></a>

### LocalFileSink

```python
class LocalFileSink(FileSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/local.py#L19)

A destination that writes data to the local filesystem.

Handles writing data to local files with support for both creating new files
and appending to existing ones.

<a id="quixstreams.sinks.community.file.local.LocalFileSink.__init__"></a>

#### LocalFileSink.\_\_init\_\_

```python
def __init__(append: bool = False,
             directory: str = "",
             format: Union[FormatName, Format] = "json") -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/local.py#L26)

Initialize the local destination.

**Arguments**:

- `append`: If True, append to existing files instead of creating new
ones by selecting the lexicographical last file in the given directory
(or creates one).
Defaults to False.
- `directory`: Base directory path for storing files. Defaults to
current directory.
- `format`: Data serialization format, either as a string
("json", "parquet") or a Format instance.

**Raises**:

- `AppendNotSupported`: If append=True but given format does not support it.

<a id="quixstreams.sinks.community.file.azure"></a>

## quixstreams.sinks.community.file.azure

<a id="quixstreams.sinks.community.file.azure.AzureContainerNotFoundError"></a>

### AzureContainerNotFoundError

```python
class AzureContainerNotFoundError(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/azure.py#L29)

Raised when the specified Azure File container does not exist.

<a id="quixstreams.sinks.community.file.azure.AzureContainerAccessDeniedError"></a>

### AzureContainerAccessDeniedError

```python
class AzureContainerAccessDeniedError(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/azure.py#L33)

Raised when the specified Azure File container access is denied.

<a id="quixstreams.sinks.community.file.azure.AzureFileSink"></a>

### AzureFileSink

```python
class AzureFileSink(FileSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/azure.py#L37)

A destination that writes data to Microsoft Azure File.

Handles writing data to Azure containers using the Azure Blob SDK. Credentials can
be provided directly or via environment variables.

<a id="quixstreams.sinks.community.file.azure.AzureFileSink.__init__"></a>

#### AzureFileSink.\_\_init\_\_

```python
def __init__(
    azure_connection_string: str,
    azure_container: str,
    directory: str = "",
    format: Union[FormatName, Format] = "json",
    on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
    on_client_connect_failure: Optional[ClientConnectFailureCallback] = None
) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/azure.py#L45)

Initialize the Azure File destination.

**Arguments**:

- `azure_connection_string`: Azure client authentication string.
- `azure_container`: Azure container name.
- `directory`: Base directory path for storing files. Defaults to
current directory.
- `format`: Data serialization format, either as a string
("json", "parquet") or a Format instance.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

**Raises**:

- `AzureContainerNotFoundError`: If the specified container doesn't exist.
- `AzureContainerAccessDeniedError`: If access to the container is denied.

<a id="quixstreams.sinks.community.file"></a>

## quixstreams.sinks.community.file

<a id="quixstreams.sinks.community.file.s3"></a>

## quixstreams.sinks.community.file.s3

<a id="quixstreams.sinks.community.file.s3.S3BucketNotFoundError"></a>

### S3BucketNotFoundError

```python
class S3BucketNotFoundError(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/s3.py#L29)

Raised when the specified S3 bucket does not exist.

<a id="quixstreams.sinks.community.file.s3.S3BucketAccessDeniedError"></a>

### S3BucketAccessDeniedError

```python
class S3BucketAccessDeniedError(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/s3.py#L33)

Raised when the specified S3 bucket access is denied.

<a id="quixstreams.sinks.community.file.s3.S3FileSink"></a>

### S3FileSink

```python
class S3FileSink(FileSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/s3.py#L37)

A sink that writes data batches to files using configurable formats and
destinations.

The sink groups messages by their topic and partition, ensuring data from the
same source is stored together. Each batch is serialized using the specified
format (e.g., JSON, Parquet) before being written to the configured
destination.

The destination determines the storage location and write behavior. By default,
it uses LocalDestination for writing to the local filesystem, but can be
configured to use other storage backends (e.g., cloud storage).

<a id="quixstreams.sinks.community.file.s3.S3FileSink.__init__"></a>

#### S3FileSink.\_\_init\_\_

```python
def __init__(bucket: str,
             aws_access_key_id: Optional[str] = getenv("AWS_ACCESS_KEY_ID"),
             aws_secret_access_key: Optional[str] = getenv(
                 "AWS_SECRET_ACCESS_KEY"),
             region_name: Optional[str] = getenv("AWS_REGION",
                                                 getenv("AWS_DEFAULT_REGION")),
             endpoint_url: Optional[str] = getenv("AWS_ENDPOINT_URL_S3"),
             directory: str = "",
             format: Union[FormatName, Format] = "json",
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None,
             **kwargs) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/s3.py#L51)

Initialize the S3 destination.

**Arguments**:

- `bucket`: Name of the S3 bucket to write to.
- `aws_access_key_id`: AWS access key ID. Defaults to AWS_ACCESS_KEY_ID
environment variable.
- `aws_secret_access_key`: AWS secret access key. Defaults to
AWS_SECRET_ACCESS_KEY environment variable.
- `region_name`: AWS region name. Defaults to AWS_REGION or
AWS_DEFAULT_REGION environment variable.
- `endpoint_url`: the endpoint URL to use; only required for connecting
to a locally hosted S3.
NOTE: can alternatively set the AWS_ENDPOINT_URL_S3 environment variable
- `kwargs`: Additional keyword arguments passed to boto3.client.

**Raises**:

- `S3BucketNotFoundError`: If the specified bucket doesn't exist.
- `S3BucketAccessDeniedError`: If access to the bucket is denied.

<a id="quixstreams.sinks.community.file.base"></a>

## quixstreams.sinks.community.file.base

<a id="quixstreams.sinks.community.file.base.FileSink"></a>

### FileSink

```python
class FileSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/base.py#L24)

A sink that writes data batches to files using configurable formats and
destinations.

The sink groups messages by their topic and partition, ensuring data from the
same source is stored together. Each batch is serialized using the specified
format (e.g., JSON, Parquet) before being written to the configured
destination.

The destination determines the storage location and write behavior. By default,
it uses LocalDestination for writing to the local filesystem, but can be
configured to use other storage backends (e.g., cloud storage).

<a id="quixstreams.sinks.community.file.base.FileSink.__init__"></a>

#### FileSink.\_\_init\_\_

```python
def __init__(
    directory: str = "",
    format: Union[FormatName, Format] = "json",
    on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
    on_client_connect_failure: Optional[ClientConnectFailureCallback] = None
) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/base.py#L38)

Initialize the FileSink with the specified configuration.

**Arguments**:

- `directory`: Base directory path for storing files. Defaults to
current directory.
- `format`: Data serialization format, either as a string
("json", "parquet") or a Format instance.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sinks.community.file.base.FileSink.setup"></a>

#### FileSink.setup

```python
@abstractmethod
def setup()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/base.py#L76)

Authenticate and validate connection here

<a id="quixstreams.sinks.community.file.base.FileSink.write"></a>

#### FileSink.write

```python
def write(batch: SinkBatch) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/file/base.py#L90)

Write a batch of data using the configured format.

**Arguments**:

- `batch`: The batch of data to write.

<a id="quixstreams.sinks.community.mongodb"></a>

## quixstreams.sinks.community.mongodb

<a id="quixstreams.sinks.community.mongodb.MongoDBSink"></a>

### MongoDBSink

```python
class MongoDBSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/mongodb.py#L66)

<a id="quixstreams.sinks.community.mongodb.MongoDBSink.__init__"></a>

#### MongoDBSink.\_\_init\_\_

```python
def __init__(host: str,
             db: str,
             collection: str,
             username: Optional[str] = None,
             password: Optional[str] = None,
             port: int = 27017,
             document_matcher: Callable[
                 [SinkItem], MongoQueryFilter] = _default_document_matcher,
             update_method: Literal["UpdateOne", "UpdateMany",
                                    "ReplaceOne"] = "UpdateOne",
             upsert: bool = True,
             add_message_metadata: bool = False,
             add_topic_metadata: bool = False,
             authentication_timeout_ms: int = 15000,
             value_selector: Optional[Callable[[MongoValue],
                                               MongoValue]] = None,
             **kwargs) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/mongodb.py#L67)

A connector to sink processed data to MongoDB in batches.

**Arguments**:

- `host`: MongoDB hostname; example "localhost"
- `db`: MongoDB database name
- `collection`: MongoDB collection name
- `username`: username, if authentication is required
- `password`: password, if authentication is required
- `port`: port used by MongoDB host if not using the default of 27017
- `document_matcher`: How documents are selected to update.
A callable that accepts a `BatchItem` and returns a MongoDB "query filter".
If no match, will insert if `upsert=True`, where `_id` will be either the
included value if specified, else a random `ObjectId`.
- Default: matches on `_id`, with `_id` assumed to be the kafka key.
- `upsert`: Create documents if no matches with `document_matcher`.
- `update_method`: How documents found with `document_matcher` are updated.
'Update*' options will only update fields included in the kafka message.
'Replace*' option fully replaces the document with the contents of kafka message.
"UpdateOne": Updates the first matching document (usually based on `_id`).
"UpdateMany": Updates ALL matching documents (usually NOT based on `_id`).
"ReplaceOne": Replaces the first matching document (usually based on `_id`).
Default: "UpdateOne".
- `add_message_metadata`: add key, timestamp, and headers as `__{field}`
- `add_topic_metadata`: add topic, partition, and offset as `__{field}`
- `value_selector`: An optional callable that allows final editing of the
outgoing document (right before submitting it).
Largely used when a field is necessary for `document_matcher`,
but not otherwise.
NOTE: metadata is added before this step, so don't accidentally
exclude it here!

<a id="quixstreams.sinks.community.mongodb.MongoDBSink.write"></a>

#### MongoDBSink.write

```python
def write(batch: SinkBatch) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/mongodb.py#L162)

Note: Transactions could be an option here, but then each record requires a
network call, and the transaction has size limits...so `bulk_write` is used
instead, with the downside that duplicate writes may occur if errors arise.

<a id="quixstreams.sinks.community.bigquery"></a>

## quixstreams.sinks.community.bigquery

<a id="quixstreams.sinks.community.bigquery.BigQuerySink"></a>

### BigQuerySink

```python
class BigQuerySink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/bigquery.py#L60)

<a id="quixstreams.sinks.community.bigquery.BigQuerySink.__init__"></a>

#### BigQuerySink.\_\_init\_\_

```python
def __init__(project_id: str,
             location: str,
             dataset_id: str,
             table_name: str,
             service_account_json: Optional[str] = None,
             schema_auto_update: bool = True,
             ddl_timeout: float = 10.0,
             insert_timeout: float = 10.0,
             retry_timeout: float = 30.0,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None,
             **kwargs)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/bigquery.py#L61)

A connector to sink processed data to Google Cloud BigQuery.

It batches the processed records in memory per topic partition, and flushes them to BigQuery at the checkpoint.

>***NOTE***: BigQuerySink can accept only dictionaries.
> If the record values are not dicts, you need to convert them to dicts before
> sinking.

The column names and types are inferred from individual records.
Each key in the record's dictionary will be inserted as a column to the resulting BigQuery table.

If the column is not present in the schema, the sink will try to add new nullable columns on the fly with types inferred from individual values.
The existing columns will not be affected.
To disable this behavior, pass `schema_auto_update=False` and define the necessary schema upfront.
The minimal schema must define two columns: "timestamp" of type TIMESTAMP, and "__key" with a type of the expected message key.

**Arguments**:

- `project_id`: a Google project id.
- `location`: a BigQuery location.
- `dataset_id`: a BigQuery dataset id.
If the dataset does not exist, the sink will try to create it.
- `table_name`: BigQuery table name.
If the table does not exist, the sink will try to create it with a default schema.
- `service_account_json`: an optional JSON string with service account credentials
to connect to BigQuery.
The internal `google.cloud.bigquery.Client` will use the Application Default Credentials if not provided.
See https://cloud.google.com/docs/authentication/provide-credentials-adc for more info.
Default - `None`.
- `schema_auto_update`: if True, the sink will try to create a dataset and a table if they don't exist.
It will also add missing columns on the fly with types inferred from individual values.
- `ddl_timeout`: a timeout for a single DDL operation (adding tables, columns, etc.).
Default - 10s.
- `insert_timeout`: a timeout for a single INSERT operation.
Default - 10s.
- `retry_timeout`: a total timeout for each request to BigQuery API.
During this timeout, a request can be retried according
to the client's default retrying policy.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.
- `kwargs`: Additional keyword arguments passed to `bigquery.Client`.

<a id="quixstreams.sinks.community.kinesis"></a>

## quixstreams.sinks.community.kinesis

<a id="quixstreams.sinks.community.kinesis.KinesisStreamNotFoundError"></a>

### KinesisStreamNotFoundError

```python
class KinesisStreamNotFoundError(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kinesis.py#L28)

Raised when the specified Kinesis stream does not exist.

<a id="quixstreams.sinks.community.kinesis.KinesisSink"></a>

### KinesisSink

```python
class KinesisSink(BaseSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kinesis.py#L32)

<a id="quixstreams.sinks.community.kinesis.KinesisSink.__init__"></a>

#### KinesisSink.\_\_init\_\_

```python
def __init__(
        stream_name: str,
        aws_access_key_id: Optional[str] = getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key: Optional[str] = getenv("AWS_SECRET_ACCESS_KEY"),
        region_name: Optional[str] = getenv("AWS_REGION",
                                            getenv("AWS_DEFAULT_REGION")),
        aws_endpoint_url: Optional[str] = getenv("AWS_ENDPOINT_URL_KINESIS"),
        value_serializer: Callable[[Any], str] = json.dumps,
        key_serializer: Callable[[Any], str] = bytes.decode,
        on_client_connect_success: Optional[
            ClientConnectSuccessCallback] = None,
        on_client_connect_failure: Optional[
            ClientConnectFailureCallback] = None,
        **kwargs) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kinesis.py#L33)

Initialize the KinesisSink.

**Arguments**:

- `stream_name`: Kinesis stream name.
- `aws_access_key_id`: AWS access key ID.
- `aws_secret_access_key`: AWS secret access key.
- `region_name`: AWS region name (e.g., 'us-east-1').
- `value_serializer`: Function to serialize the value to string
(defaults to json.dumps).
- `key_serializer`: Function to serialize the key to string
(defaults to bytes.decode).
- `kwargs`: Additional keyword arguments passed to boto3.client.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sinks.community.kinesis.KinesisSink.add"></a>

#### KinesisSink.add

```python
def add(value: Any, key: Any, timestamp: int, headers: HeadersTuples,
        topic: str, partition: int, offset: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kinesis.py#L103)

Buffer a record for the Kinesis stream.

Records are buffered until the batch size reaches 500, at which point
they are sent immediately. If the batch size is less than 500, records
will be sent when the flush method is called.

<a id="quixstreams.sinks.community.kinesis.KinesisSink.flush"></a>

#### KinesisSink.flush

```python
def flush() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kinesis.py#L133)

Flush all records buffered so far.

This method sends any outstanding records that have not yet been sent
because the batch size was less than 500. It waits for all futures to
complete, ensuring that all records are successfully sent to the Kinesis
stream.

<a id="quixstreams.sinks.community.neo4j"></a>

## quixstreams.sinks.community.neo4j

<a id="quixstreams.sinks.community.neo4j.Neo4jSink"></a>

### Neo4jSink

```python
class Neo4jSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/neo4j.py#L32)

<a id="quixstreams.sinks.community.neo4j.Neo4jSink.__init__"></a>

#### Neo4jSink.\_\_init\_\_

```python
def __init__(host: str,
             port: int,
             username: str,
             password: str,
             cypher_query: str,
             chunk_size: int = 10000,
             **kwargs) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/neo4j.py#L33)

A connector to sink processed data to Neo4j.

**Arguments**:

- `host`: The Neo4j database hostname.
- `port`: The Neo4j database port.
- `username`: The Neo4j database username.
- `password`: The Neo4j database password.
- `cypher_query`: A Cypher Query to execute on each record.
Behavior attempts to match other Neo4j connectors:
- Uses "dot traversal" for (nested) dict key access; ex: "col_x.col_y.col_z"
- Message value is bound to the alias "event"; ex: "event.field_a".
- Message key, value, header and timestamp are bound to "__{attr}"; ex: "__key".
- `chunk_size`: Adjust the size of a Neo4j transactional chunk.
- This does NOT affect how many records can be written/flushed at once.
- The chunks are committed only if ALL of them succeed.
- Larger chunks are generally more efficient, but can encounter size issues.
- This is only necessary to adjust when messages are especially large.
- `kwargs`: Additional keyword arguments passed to the
`neo4j.GraphDatabase.driver` instance.

Example Usage:

```
from quixstreams import Application
from quixstreams.sinks.community.neo4j import Neo4jSink

app = Application(broker_address="localhost:9092")
topic = app.topic("topic-name")

# records structured as:
# {"name": {"first": "John", "last": "Doe"}, "age": 28, "city": "Los Angeles"}

# This assumes the given City nodes exist.
# Notice the use of "event" to reference the message value.
# Could also do things like __key, or __value.name.first.
cypher_query = '''
MERGE (p:Person {first_name: event.name.first, last_name: event.name.last})
SET p.age = event.age
MERGE (c:City {name: event.city})
MERGE (p)-[:LIVES_IN]->(c)
'''

# Configure the sink
neo4j_sink = Neo4jSink(
    host="localhost",
    port=7687,
    username="neo4j",
    password="local_password",
    cypher_query=cypher_query,
)

sdf = app.dataframe(topic=topic)
sdf.sink(neo4j_sink)

if __name__ == "__main__":
    app.run()
```

<a id="quixstreams.sinks.community"></a>

## quixstreams.sinks.community

This module contains Sinks developed and maintained by the members of Quix Streams community.

<a id="quixstreams.sinks.community.tdengine.sink"></a>

## quixstreams.sinks.community.tdengine.sink

<a id="quixstreams.sinks.community.tdengine.sink.TDengineSink"></a>

### TDengineSink

```python
class TDengineSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/sink.py#L50)

<a id="quixstreams.sinks.community.tdengine.sink.TDengineSink.__init__"></a>

#### TDengineSink.\_\_init\_\_

```python
def __init__(host: str,
             database: str,
             supertable: SupertableSetter,
             subtable: SubtableNameSetter,
             fields_keys: FieldsSetter = (),
             tags_keys: TagsSetter = (),
             time_setter: Optional[TimeSetter] = None,
             time_precision: TimePrecision = "ms",
             allow_missing_fields: bool = False,
             include_metadata_tags: bool = False,
             convert_ints_to_floats: bool = False,
             batch_size: int = 1000,
             enable_gzip: bool = True,
             request_timeout_ms: int = 10_000,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None,
             verify_ssl: bool = True,
             username: str = "",
             password: str = "",
             token: str = "",
             max_retries: int = 5,
             retry_backoff_factor: float = 1.0)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/sink.py#L51)

A connector to sink processed data to TDengine.

It batches the processed records in memory per topic partition, converts
them to the InfluxDB line protocol, and flushes them to TDengine at the checkpoint.

>***NOTE***: TDengineSink can accept only dictionaries.
> If the record values are not dicts, you need to convert them to dicts before
> sinking.

**Arguments**:

- `token`: TDengine cloud token
- `host`: TDengine host in format "http[s]://<host>[:<port>]".
- `username`: TDengine username
- `password`: TDengine password
- `verify_ssl`: if `True`, verifies the SSL certificate.
Default - `True`.
- `database`: database name
- `supertable`: supertable name as a string.
Also accepts a single-argument callable that receives the current message
data as a dict and returns a string.
- `subtable`: subtable name as a string.
Also accepts a single-argument callable that receives the current message
data as a dict and returns a string.
If the subtable name is empty string, a hash value will be generated from the data as the subtable name.
- `fields_keys`: an iterable (list) of strings used as InfluxDB line protocol "fields".
Also accepts a single argument callable that receives the current message
data as a dict and returns an iterable of strings.
- If present, it must not overlap with "tags_keys".
- If empty, the whole record value will be used.
>***NOTE*** The fields' values can only be strings, floats, integers, or booleans.
Default - `()`.
- `tags_keys`: an iterable (list) of strings used as InfluxDB line protocol "tags".
Also accepts a single-argument callable that receives the current message
data as a dict and returns an iterable of strings.
- If present, it must not overlap with "fields_keys".
- Given keys are popped from the value dictionary since the same key
cannot be both a tag and field.
- If empty, no tags will be sent.
>***NOTE***: always converts tag values to strings.
Default - `()`.
- `time_setter`: an optional column name to use as "time" when convert to InfluxDB line protocol.
Also accepts a callable which receives the current message data and
returns either the desired time or `None` (use default).
The time can be an `int`, `string` (RFC3339 format), or `datetime`.
The time must match the `time_precision` argument if not a `datetime` object, else raises.
By default, a record's kafka timestamp with "ms" time precision is used.
- `time_precision`: a time precision to use when convert to InfluxDB line protocol.
Possible values: "ms", "ns", "us", "s".
Default - `"ms"`.
- `allow_missing_fields`: if `True`, skip the missing fields keys, else raise `KeyError`.
Default - `False`
- `include_metadata_tags`: if True, includes record's key, topic,
and partition as tags.
Default - `False`.
- `convert_ints_to_floats`: if True, converts all integer values to floats.
Default - `False`.
- `batch_size`: how many records to write to TDengine in one request.
Note that it only affects the size of one write request, and not the number
of records flushed on each checkpoint.
Default - `1000`.
- `enable_gzip`: if True, enables gzip compression for writes.
Default - `True`.
- `request_timeout_ms`: an HTTP request timeout in milliseconds.
Default - `10000`.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.
- `max_retries`: maximum number of retries for failed requests.
Default - `5`.
- `retry_backoff_factor`: a backoff factor applied between retry attempts starting from the second retry.
The sleep duration between retries is calculated as `{backoff factor} * (2 ** ({number of previous retries}))` seconds.
Default - `1.0`.

<a id="quixstreams.sinks.community.tdengine.date_utils"></a>

## quixstreams.sinks.community.tdengine.date\_utils

Utils to get right Date parsing function.

<a id="quixstreams.sinks.community.tdengine.date_utils.DateHelper"></a>

### DateHelper

```python
class DateHelper()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/date_utils.py#L27)

DateHelper to groups different implementations of date operations.

If you would like to serialize the query results to custom timezone, you can use following code:

.. code-block:: python

    from influxdb_client.client.util import date_utils
    from influxdb_client.client.util.date_utils import DateHelper
    import dateutil.parser
    from dateutil import tz

    def parse_date(date_string: str):
        return dateutil.parser.parse(date_string).astimezone(tz.gettz('ETC/GMT+2'))

    date_utils.date_helper = DateHelper()
    date_utils.date_helper.parse_date = parse_date

<a id="quixstreams.sinks.community.tdengine.date_utils.DateHelper.__init__"></a>

#### DateHelper.\_\_init\_\_

```python
def __init__(timezone: datetime.tzinfo = tz.utc) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/date_utils.py#L47)

Initialize defaults.

**Arguments**:

- `timezone`: Default timezone used for serialization "datetime" without "tzinfo".
Default value is "UTC".

<a id="quixstreams.sinks.community.tdengine.date_utils.DateHelper.parse_date"></a>

#### DateHelper.parse\_date

```python
def parse_date(date_string: str)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/date_utils.py#L56)

Parse string into Date or Timestamp.

**Returns**:

Returns a :class:`datetime.datetime` object or compliant implementation
like :class:`class 'pandas._libs.tslibs.timestamps.Timestamp`

<a id="quixstreams.sinks.community.tdengine.date_utils.DateHelper.to_nanoseconds"></a>

#### DateHelper.to\_nanoseconds

```python
def to_nanoseconds(delta)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/date_utils.py#L65)

Get number of nanoseconds in timedelta.

Solution comes from v1 client. Thx.
https://github.com/influxdata/influxdb-python/pull/811

<a id="quixstreams.sinks.community.tdengine.date_utils.DateHelper.to_utc"></a>

#### DateHelper.to\_utc

```python
def to_utc(value: datetime)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/date_utils.py#L78)

Convert datetime to UTC timezone.

**Arguments**:

- `value`: datetime

**Returns**:

datetime in UTC

<a id="quixstreams.sinks.community.tdengine"></a>

## quixstreams.sinks.community.tdengine

<a id="quixstreams.sinks.community.tdengine.point"></a>

## quixstreams.sinks.community.tdengine.point

<a id="quixstreams.sinks.community.tdengine.point.Point"></a>

### Point

```python
class Point()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/point.py#L52)

<a id="quixstreams.sinks.community.tdengine.point.Point.__init__"></a>

#### Point.\_\_init\_\_

```python
def __init__(measurement_name)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/point.py#L53)

Initialize defaults.

<a id="quixstreams.sinks.community.tdengine.point.Point.from_dict"></a>

#### Point.from\_dict

```python
@classmethod
def from_dict(cls,
              dictionary: dict,
              write_precision: str = DEFAULT_WRITE_PRECISION,
              **kwargs)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/point.py#L63)

Initialize point from 'dict' structure.

The expected dict structure is:
    - measurement
    - tags
    - fields
    - time

Example:
    .. code-block:: python

        # Use default dictionary structure
        dict_structure = {
            "measurement": "h2o_feet",
            "tags": {"location": "coyote_creek"},
            "fields": {"water_level": 1.0},
            "time": 1
        }
        point = Point.from_dict(dict_structure, "ns")

Example:
    .. code-block:: python

        # Use custom dictionary structure
        dictionary = {
            "name": "sensor_pt859",
            "location": "warehouse_125",
            "version": "2021.06.05.5874",
            "pressure": 125,
            "temperature": 10,
            "created": 1632208639,
        }
        point = Point.from_dict(dictionary,
                                write_precision=WritePrecision.S,
                                record_measurement_key="name",
                                record_time_key="created",
                                record_tag_keys=["location", "version"],
                                record_field_keys=["pressure", "temperature"])

Int Types:
    The following example shows how to configure the types of integers fields.
    It is useful when you want to serialize integers always as ``float`` to avoid ``field type conflict``
    or use ``unsigned 64-bit integer`` as the type for serialization.

    .. code-block:: python

        # Use custom dictionary structure
        dict_structure = {
            "measurement": "h2o_feet",
            "tags": {"location": "coyote_creek"},
            "fields": {
                "water_level": 1.0,
                "some_counter": 108913123234
            },
            "time": 1
        }

        point = Point.from_dict(dict_structure, field_types={"some_counter": "uint"})

**Arguments**:

- `dictionary`: dictionary for serialize into data Point
- `write_precision`: sets the precision for the supplied time values
- `record_measurement_key`: key of dictionary with specified measurement
- `record_measurement_name`: static measurement name for data Point
- `record_time_key`: key of dictionary with specified timestamp
- `record_tag_keys`: list of dictionary keys to use as a tag
- `record_field_keys`: list of dictionary keys to use as a field
- `field_types`: optional dictionary to specify types of serialized fields. Currently, is supported customization for integer types.
Possible integers types:
  - ``int`` - serialize integers as "**Signed 64-bit integers**" - ``9223372036854775807i`` (default behaviour)
  - ``uint`` - serialize integers as "**Unsigned 64-bit integers**" - ``9223372036854775807u``
  - ``float`` - serialize integers as "**IEEE-754 64-bit floating-point numbers**". Useful for unify number types in your pipeline to avoid field type conflict - ``9223372036854775807``
The ``field_types`` can be also specified as part of incoming dictionary. For more info see an example above.

**Returns**:

new data point

<a id="quixstreams.sinks.community.tdengine.point.Point.time"></a>

#### Point.time

```python
def time(time, write_precision=DEFAULT_WRITE_PRECISION)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/point.py#L195)

Specify timestamp for DataPoint with declared precision.

If time doesn't have specified timezone we assume that timezone is UTC.

Examples::
    Point("h2o").field("val", 1).time("2009-11-10T23:00:00.123456Z")
    Point("h2o").field("val", 1).time(1257894000123456000)
    Point("h2o").field("val", 1).time(datetime(2009, 11, 10, 23, 0, 0, 123456))
    Point("h2o").field("val", 1).time(1257894000123456000, write_precision=WritePrecision.NS)

**Arguments**:

- `time`: the timestamp for your data
- `write_precision`: sets the precision for the supplied time values

**Returns**:

this point

<a id="quixstreams.sinks.community.tdengine.point.Point.tag"></a>

#### Point.tag

```python
def tag(key, value)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/point.py#L216)

Add tag with key and value.

<a id="quixstreams.sinks.community.tdengine.point.Point.field"></a>

#### Point.field

```python
def field(field, value)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/point.py#L221)

Add field with key and value.

<a id="quixstreams.sinks.community.tdengine.point.Point.to_line_protocol"></a>

#### Point.to\_line\_protocol

```python
def to_line_protocol(precision=None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/point.py#L226)

Create LineProtocol.

**Arguments**:

- `precision`: required precision of LineProtocol. If it's not set then use the precision from ``Point``.

<a id="quixstreams.sinks.community.tdengine.point.Point.write_precision"></a>

#### Point.write\_precision

```python
@property
def write_precision()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/point.py#L251)

Get precision.

<a id="quixstreams.sinks.community.tdengine.point.Point.set_str_rep"></a>

#### Point.set\_str\_rep

```python
@classmethod
def set_str_rep(cls, rep_function)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/tdengine/point.py#L256)

Set the string representation for all Points.

<a id="quixstreams.sinks.community.mqtt"></a>

## quixstreams.sinks.community.mqtt

<a id="quixstreams.sinks.community.mqtt.MQTTSink"></a>

### MQTTSink

```python
class MQTTSink(BaseSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/mqtt.py#L35)

A sink that publishes messages to an MQTT broker.

<a id="quixstreams.sinks.community.mqtt.MQTTSink.__init__"></a>

#### MQTTSink.\_\_init\_\_

```python
def __init__(client_id: str,
             server: str,
             port: int,
             topic_root: str,
             username: str = None,
             password: str = None,
             version: ProtocolVersion = "3.1.1",
             tls_enabled: bool = True,
             key_serializer: Callable[[Any], str] = bytes.decode,
             value_serializer: Callable[[Any], str] = json.dumps,
             qos: Literal[0, 1] = 1,
             mqtt_flush_timeout_seconds: int = 10,
             retain: Union[bool, Callable[[Any], bool]] = False,
             properties: Optional[MqttPropertiesHandler] = None,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/mqtt.py#L40)

Initialize the MQTTSink.

**Arguments**:

- `client_id`: MQTT client identifier.
- `server`: MQTT broker server address.
- `port`: MQTT broker server port.
- `topic_root`: Root topic to publish messages to.
- `username`: Username for MQTT broker authentication. Default = None
- `password`: Password for MQTT broker authentication. Default = None
- `version`: MQTT protocol version ("3.1", "3.1.1", or "5"). Defaults to 3.1.1
- `tls_enabled`: Whether to use TLS encryption. Default = True
- `key_serializer`: How to serialize the MQTT message key for producing.
- `value_serializer`: How to serialize the MQTT message value for producing.
- `qos`: Quality of Service level (0 or 1; 2 not yet supported) Default = 1.
- `mqtt_flush_timeout_seconds`: how long to wait for publish acknowledgment
of MQTT messages before failing. Default = 10.
- `retain`: Retain last message for new subscribers. Default = False.
Also accepts a callable that uses the current message value as input.
- `properties`: An optional Properties instance for messages. Default = None.
Also accepts a callable that uses the current message value as input.
    :param on_client_connect_success: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sinks.community.redis"></a>

## quixstreams.sinks.community.redis

<a id="quixstreams.sinks.community.redis.RedisSink"></a>

### RedisSink

```python
class RedisSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/redis.py#L26)

<a id="quixstreams.sinks.community.redis.RedisSink.__init__"></a>

#### RedisSink.\_\_init\_\_

```python
def __init__(host: str,
             port: int,
             db: int,
             value_serializer: Callable[[Any], Union[bytes, str]] = json.dumps,
             key_serializer: Optional[Callable[[Any, Any], Union[bytes,
                                                                 str]]] = None,
             password: Optional[str] = None,
             socket_timeout: float = 30.0,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None,
             **kwargs) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/redis.py#L27)

A connector to sink processed data to Redis.

It batches the processed records in memory per topic partition, and flushes them to Redis at the checkpoint.

**Arguments**:

- `host`: Redis host.
- `port`: Redis port.
- `db`: Redis DB number.
- `value_serializer`: a callable to serialize the value to string or bytes
(defaults to json.dumps).
- `key_serializer`: an optional callable to serialize the key to string or bytes.
If not provided, the Kafka message key will be used as is.
- `password`: Redis password, optional.
- `socket_timeout`: Redis socket timeout.
Default - 30s.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.
- `kwargs`: Additional keyword arguments passed to the `redis.Redis` instance.

<a id="quixstreams.sinks.community.iceberg"></a>

## quixstreams.sinks.community.iceberg

<a id="quixstreams.sinks.community.iceberg.AWSIcebergConfig"></a>

### AWSIcebergConfig

```python
class AWSIcebergConfig(BaseIcebergConfig)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/iceberg.py#L49)

<a id="quixstreams.sinks.community.iceberg.AWSIcebergConfig.__init__"></a>

#### AWSIcebergConfig.\_\_init\_\_

```python
def __init__(aws_s3_uri: str,
             aws_region: Optional[str] = None,
             aws_access_key_id: Optional[str] = None,
             aws_secret_access_key: Optional[str] = None,
             aws_session_token: Optional[str] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/iceberg.py#L50)

Configure IcebergSink to work with AWS Glue.

**Arguments**:

- `aws_s3_uri`: The S3 URI where the table data will be stored
(e.g., 's3://your-bucket/warehouse/').
- `aws_region`: The AWS region for the S3 bucket and Glue catalog.
- `aws_access_key_id`: the AWS access key ID.
NOTE: can alternatively set the AWS_ACCESS_KEY_ID environment variable
when using AWS Glue.
- `aws_secret_access_key`: the AWS secret access key.
NOTE: can alternatively set the AWS_SECRET_ACCESS_KEY environment variable
when using AWS Glue.
- `aws_session_token`: a session token (or will be generated for you).
NOTE: can alternatively set the AWS_SESSION_TOKEN environment variable when
using AWS Glue.

<a id="quixstreams.sinks.community.iceberg.IcebergSink"></a>

### IcebergSink

```python
class IcebergSink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/iceberg.py#L83)

IcebergSink writes batches of data to an Apache Iceberg table.

The data will by default include the kafka message key, value, and timestamp.

It serializes incoming data batches into Parquet format and appends them to the
Iceberg table, updating the table schema as necessary.

Currently, supports Apache Iceberg hosted in:

- AWS

Supported data catalogs:

- AWS Glue

**Arguments**:

- `table_name`: The name of the Iceberg table.
- `config`: An IcebergConfig with all the various connection parameters.
- `data_catalog_spec`: data cataloger to use (ex. for AWS Glue, "aws_glue").
- `schema`: The Iceberg table schema. If None, a default schema is used.
- `partition_spec`: The partition specification for the table.
If None, a default is used.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
    Callback should accept the raised Exception as an argument.
    Callback must resolve (or propagate/re-raise) the Exception.

Example setup using an AWS-hosted Iceberg with AWS Glue:

```
from quixstreams import Application
from quixstreams.sinks.community.iceberg import IcebergSink, AWSIcebergConfig

# Configure S3 bucket credentials
iceberg_config = AWSIcebergConfig(
    aws_s3_uri="", aws_region="", aws_access_key_id="", aws_secret_access_key=""
)

# Configure the sink to write data to S3 with the AWS Glue catalog spec
iceberg_sink = IcebergSink(
    table_name="glue.sink-test",
    config=iceberg_config,
    data_catalog_spec="aws_glue",
)

app = Application(broker_address='localhost:9092', auto_offset_reset="earliest")
topic = app.topic('sink_topic')

# Do some processing here
sdf = app.dataframe(topic=topic).print(metadata=True)

# Sink results to the IcebergSink
sdf.sink(iceberg_sink)


if __name__ == "__main__":
    # Start the application
    app.run()
```

<a id="quixstreams.sinks.community.iceberg.IcebergSink.write"></a>

#### IcebergSink.write

```python
def write(batch: SinkBatch)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/iceberg.py#L199)

Writes a batch of data to the Iceberg table.

Implements retry logic to handle concurrent write conflicts.

**Arguments**:

- `batch`: The batch of data to write.

<a id="quixstreams.sinks.community.kafka"></a>

## quixstreams.sinks.community.kafka

<a id="quixstreams.sinks.community.kafka.KafkaReplicatorSink"></a>

### KafkaReplicatorSink

```python
class KafkaReplicatorSink(BaseSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kafka.py#L22)

A sink that produces data to an external Kafka cluster.

This sink uses the same serialization approach as the Quix Application.

Example Snippet:

```python
from quixstreams import Application
from quixstreams.sinks.community.kafka import KafkaReplicatorSink

app = Application(
    consumer_group="group",
)

topic = app.topic("input-topic")

# Define the external Kafka cluster configuration
kafka_sink = KafkaReplicatorSink(
    broker_address="external-kafka:9092",
    topic_name="output-topic",
    value_serializer="json",
    key_serializer="bytes",
)

sdf = app.dataframe(topic=topic)
sdf.sink(kafka_sink)

app.run()
```

<a id="quixstreams.sinks.community.kafka.KafkaReplicatorSink.__init__"></a>

#### KafkaReplicatorSink.\_\_init\_\_

```python
def __init__(
    broker_address: Union[str, ConnectionConfig],
    topic_name: str,
    value_serializer: SerializerType = "json",
    key_serializer: SerializerType = "bytes",
    producer_extra_config: Optional[dict] = None,
    flush_timeout: float = 10.0,
    origin_topic: Optional[Topic] = None,
    auto_create_sink_topic: bool = True,
    on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
    on_client_connect_failure: Optional[ClientConnectFailureCallback] = None
) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kafka.py#L55)

**Arguments**:

- `broker_address`: The connection settings for the external Kafka cluster.
Accepts string with Kafka broker host and port formatted as `<host>:<port>`,
or a ConnectionConfig object if authentication is required.
- `topic_name`: The topic name to produce to on the external Kafka cluster.
- `value_serializer`: The serializer type for values.
Default - `json`.
- `key_serializer`: The serializer type for keys.
Default - `bytes`.
- `producer_extra_config`: A dictionary with additional options that
will be passed to `confluent_kafka.Producer` as is.
Default - `None`.
- `flush_timeout`: The time in seconds the producer waits for all messages
to be delivered during flush.
Default - 10.0.
- `origin_topic`: If auto-creating the sink topic, can optionally pass the
source topic to use its configuration.
- `auto_create_sink_topic`: Whether to try to create the sink topic upon startup
Default - True
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sinks.community.kafka.KafkaReplicatorSink.setup"></a>

#### KafkaReplicatorSink.setup

```python
def setup()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kafka.py#L111)

Initialize the InternalProducer and Topic for serialization.

<a id="quixstreams.sinks.community.kafka.KafkaReplicatorSink.add"></a>

#### KafkaReplicatorSink.add

```python
def add(value: Any, key: Any, timestamp: int, headers: HeadersTuples,
        topic: str, partition: int, offset: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kafka.py#L146)

Add a message to be produced to the external Kafka cluster.

This method converts the provided data into a Row object and uses
the InternalProducer to serialize and produce it.

**Arguments**:

- `value`: The message value.
- `key`: The message key.
- `timestamp`: The message timestamp in milliseconds.
- `headers`: The message headers.
- `topic`: The source topic name.
- `partition`: The source partition.
- `offset`: The source offset.

<a id="quixstreams.sinks.community.kafka.KafkaReplicatorSink.flush"></a>

#### KafkaReplicatorSink.flush

```python
def flush() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/kafka.py#L190)

Flush the producer to ensure all messages are delivered.

This method is triggered by the Checkpoint class when it commits.
If flush fails, the checkpoint will be aborted.

<a id="quixstreams.sinks.community.pubsub"></a>

## quixstreams.sinks.community.pubsub

<a id="quixstreams.sinks.community.pubsub.PubSubTopicNotFoundError"></a>

### PubSubTopicNotFoundError

```python
class PubSubTopicNotFoundError(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/pubsub.py#L30)

Raised when the specified topic does not exist.

<a id="quixstreams.sinks.community.pubsub.PubSubSink"></a>

### PubSubSink

```python
class PubSubSink(BaseSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/pubsub.py#L34)

A sink that publishes messages to Google Cloud Pub/Sub.

<a id="quixstreams.sinks.community.pubsub.PubSubSink.__init__"></a>

#### PubSubSink.\_\_init\_\_

```python
def __init__(project_id: str,
             topic_id: str,
             service_account_json: Optional[str] = None,
             value_serializer: Callable[[Any], Union[bytes, str]] = json.dumps,
             key_serializer: Callable[[Any], str] = bytes.decode,
             flush_timeout: int = 5,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None,
             **kwargs) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/pubsub.py#L37)

Initialize the PubSubSink.

**Arguments**:

- `project_id`: GCP project ID.
- `topic_id`: Pub/Sub topic ID.
- `service_account_json`: an optional JSON string with service account credentials
to connect to Pub/Sub.
The internal `PublisherClient` will use the Application Default Credentials if not provided.
See https://cloud.google.com/docs/authentication/provide-credentials-adc for more info.
Default - `None`.
- `value_serializer`: Function to serialize the value to string or bytes
(defaults to json.dumps).
- `key_serializer`: Function to serialize the key to string
(defaults to bytes.decode).
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.
- `kwargs`: Additional keyword arguments passed to PublisherClient.

<a id="quixstreams.sinks.community.pubsub.PubSubSink.add"></a>

#### PubSubSink.add

```python
def add(value: Any, key: Any, timestamp: int, headers: HeadersTuples,
        topic: str, partition: int, offset: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/pubsub.py#L104)

Publish a message to Pub/Sub.

<a id="quixstreams.sinks.community.pubsub.PubSubSink.flush"></a>

#### PubSubSink.flush

```python
def flush() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/pubsub.py#L137)

Wait for all publish operations to complete successfully.

<a id="quixstreams.sinks.community.influxdb1"></a>

## quixstreams.sinks.community.influxdb1

<a id="quixstreams.sinks.community.influxdb1.InfluxDB1Sink"></a>

### InfluxDB1Sink

```python
class InfluxDB1Sink(BatchingSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/influxdb1.py#L50)

<a id="quixstreams.sinks.community.influxdb1.InfluxDB1Sink.__init__"></a>

#### InfluxDB1Sink.\_\_init\_\_

```python
def __init__(host: str,
             database: str,
             measurement: MeasurementSetter,
             port: int = 8086,
             username: Optional[str] = None,
             password: Optional[str] = None,
             fields_keys: FieldsSetter = (),
             tags_keys: TagsSetter = (),
             time_setter: Optional[TimeSetter] = None,
             time_precision: TimePrecision = "ms",
             allow_missing_fields: bool = False,
             include_metadata_tags: bool = False,
             convert_ints_to_floats: bool = False,
             batch_size: int = 1000,
             request_timeout_ms: int = 10_000,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/community/influxdb1.py#L58)

A connector to sink processed data to InfluxDB v1.

It batches the processed records in memory per topic partition, converts
them to the InfluxDB format, and flushes them to InfluxDB at the checkpoint.

The InfluxDB sink transparently handles backpressure if the destination instance
cannot accept more data at the moment
(e.g., when InfluxDB returns an HTTP 429 error with the "retry_after" header set).
When this happens, the sink will notify the Application to pause consuming
from the backpressured topic partition until the "retry_after" timeout elapses.

>***NOTE***: InfluxDB1Sink can accept only dictionaries.
> If the record values are not dicts, you need to convert them to dicts before
> sinking.

**Arguments**:

- `host`: InfluxDB host in format "https://<host>"
- `database`: database name
- `measurement`: measurement name as a string.
Also accepts a single-argument callable that receives the current message
data as a dict and returns a string.
- `username`: database username
- `password`: database password
- `fields_keys`: an iterable (list) of strings used as InfluxDB "fields".
Also accepts a single-argument callable that receives the current message
data as a dict and returns an iterable of strings.
- If present, it must not overlap with "tags_keys".
- If empty, the whole record value will be used.
>***NOTE*** The fields' values can only be strings, floats, integers, or booleans.
Default - `()`.
- `tags_keys`: an iterable (list) of strings used as InfluxDB "tags".
Also accepts a single-argument callable that receives the current message
data as a dict and returns an iterable of strings.
- If present, it must not overlap with "fields_keys".
- Given keys are popped from the value dictionary since the same key
cannot be both a tag and field.
- If empty, no tags will be sent.
>***NOTE***: InfluxDB client always converts tag values to strings.
Default - `()`.
- `time_setter`: an optional column name to use as "time" for InfluxDB.
Also accepts a callable which receives the current message data and
returns either the desired time or `None` (use default).
The time can be an `int`, `string` (RFC3339 format), or `datetime`.
The time must match the `time_precision` argument if not a `datetime` object, else raises.
By default, a record's kafka timestamp with "ms" time precision is used.
- `time_precision`: a time precision to use when writing to InfluxDB.
Possible values: "ms", "ns", "us", "s".
Default - `"ms"`.
- `allow_missing_fields`: if `True`, skip the missing fields keys, else raise `KeyError`.
Default - `False`
- `include_metadata_tags`: if True, includes record's key, topic,
and partition as tags.
Default - `False`.
- `convert_ints_to_floats`: if True, converts all integer values to floats.
Default - `False`.
- `batch_size`: how many records to write to InfluxDB in one request.
Note that it only affects the size of one write request, and not the number
of records flushed on each checkpoint.
Default - `1000`.
- `request_timeout_ms`: an HTTP request timeout in milliseconds.
Default - `10000`.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sinks.base.sink"></a>

## quixstreams.sinks.base.sink

<a id="quixstreams.sinks.base.sink.BaseSink"></a>

### BaseSink

```python
class BaseSink(abc.ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L24)

This is a base class for all sinks.

Subclass it and implement its methods to create your own sink.

Note that Sinks are currently in beta, and their design may change over time.

<a id="quixstreams.sinks.base.sink.BaseSink.__init__"></a>

#### BaseSink.\_\_init\_\_

```python
def __init__(on_client_connect_success: Optional[
    ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L33)

**Arguments**:

- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sinks.base.sink.BaseSink.flush"></a>

#### BaseSink.flush

```python
@abc.abstractmethod
def flush()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L54)

This method is triggered by the Checkpoint class when it commits.

You can use `flush()` to write the batched data to the destination (in case of
a batching sink), or confirm the delivery of the previously sent messages
(in case of a streaming sink).

If flush() fails, the checkpoint will be aborted.

<a id="quixstreams.sinks.base.sink.BaseSink.add"></a>

#### BaseSink.add

```python
@abc.abstractmethod
def add(value: Any, key: Any, timestamp: int, headers: HeadersTuples,
        topic: str, partition: int, offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L66)

This method is triggered on every new processed record being sent to this sink.

You can use it to accumulate batches of data before sending them outside, or
to send results right away in a streaming manner and confirm a delivery later
on flush().

<a id="quixstreams.sinks.base.sink.BaseSink.setup"></a>

#### BaseSink.setup

```python
def setup()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L84)

When applicable, set up the client here along with any validation to affirm a
valid/successful authentication/connection.

<a id="quixstreams.sinks.base.sink.BaseSink.start"></a>

#### BaseSink.start

```python
def start()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L90)

Called as part of `Application.run()` to initialize the sink's client.
Allows using a callback pattern around the connection attempt.

<a id="quixstreams.sinks.base.sink.BaseSink.on_paused"></a>

#### BaseSink.on\_paused

```python
def on_paused()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L101)

This method is triggered when the sink is paused due to backpressure, when
the `SinkBackpressureError` is raised.

Here you can react to the backpressure events.

<a id="quixstreams.sinks.base.sink.BatchingSink"></a>

### BatchingSink

```python
class BatchingSink(BaseSink)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L110)

A base class for batching sinks, that need to accumulate the data first before
sending it to the external destinations.

Examples: databases, objects stores, and other destinations where
writing every message is not optimal.

It automatically handles batching, keeping batches in memory per topic-partition.

You may subclass it and override the `write()` method to implement a custom
batching sink.

<a id="quixstreams.sinks.base.sink.BatchingSink.__init__"></a>

#### BatchingSink.\_\_init\_\_

```python
def __init__(on_client_connect_success: Optional[
    ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L126)

**Arguments**:

- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sinks.base.sink.BatchingSink.write"></a>

#### BatchingSink.write

```python
@abc.abstractmethod
def write(batch: SinkBatch)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L149)

This method implements actual writing to the external destination.

It may also raise `SinkBackpressureError` if the destination cannot accept new
writes at the moment.
When this happens, the accumulated batch is dropped and the app pauses the
corresponding topic partition.

<a id="quixstreams.sinks.base.sink.BatchingSink.add"></a>

#### BatchingSink.add

```python
def add(value: Any, key: Any, timestamp: int, headers: HeadersTuples,
        topic: str, partition: int, offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L159)

Add a new record to in-memory batch.

<a id="quixstreams.sinks.base.sink.BatchingSink.flush"></a>

#### BatchingSink.flush

```python
def flush()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L181)

Flush accumulated batches to the destination and drop them afterward.

<a id="quixstreams.sinks.base.sink.BatchingSink.on_paused"></a>

#### BatchingSink.on\_paused

```python
def on_paused()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/sink.py#L199)

When the destination is already backpressured, drop the accumulated batches.

<a id="quixstreams.sinks.base.batch"></a>

## quixstreams.sinks.base.batch

<a id="quixstreams.sinks.base.batch.SinkBatch"></a>

### SinkBatch

```python
class SinkBatch()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/batch.py#L12)

A batch to accumulate processed data by `BatchingSink` between the checkpoints.

Batches are created automatically by the implementations of `BatchingSink`.

**Arguments**:

- `topic`: a topic name
- `partition`: a partition number

<a id="quixstreams.sinks.base.batch.SinkBatch.iter_chunks"></a>

#### SinkBatch.iter\_chunks

```python
def iter_chunks(n: int) -> Iterable[Iterable[SinkItem]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/batch.py#L69)

Iterate over batch data in chunks of length n.
The last batch may be shorter.

<a id="quixstreams.sinks.base"></a>

## quixstreams.sinks.base

<a id="quixstreams.sinks.base.exceptions"></a>

## quixstreams.sinks.base.exceptions

<a id="quixstreams.sinks.base.exceptions.SinkBackpressureError"></a>

### SinkBackpressureError

```python
class SinkBackpressureError(QuixException)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sinks/base/exceptions.py#L6)

An exception to be raised by Sinks during flush() call

to signal a backpressure event to the application.

When raised, the app will drop the accumulated sink batches,
pause all assigned topic partitions for
a timeout specified in `retry_after`, and resume them when it's elapsed.

**Arguments**:

- `retry_after`: a timeout in seconds to pause for

<a id="quixstreams.sinks.base.manager"></a>

## quixstreams.sinks.base.manager

<a id="quixstreams.sinks.base.item"></a>

## quixstreams.sinks.base.item

<a id="quixstreams.utils.stream_id"></a>

## quixstreams.utils.stream\_id

<a id="quixstreams.utils"></a>

## quixstreams.utils

<a id="quixstreams.utils.settings"></a>

## quixstreams.utils.settings

<a id="quixstreams.utils.settings.BaseSettings"></a>

### BaseSettings

```python
class BaseSettings(_BaseSettings)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/utils/settings.py#L10)

<a id="quixstreams.utils.settings.BaseSettings.as_dict"></a>

#### BaseSettings.as\_dict

```python
def as_dict(plaintext_secrets: bool = False,
            include: Optional[Set[str]] = None) -> dict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/utils/settings.py#L18)

Dump any non-empty config values as a dictionary.

**Arguments**:

- `plaintext_secrets`: whether secret values are plaintext or obscured (***)
- `include`: optional list of fields to be included in the dictionary

**Returns**:

a dictionary

<a id="quixstreams.utils.pickle"></a>

## quixstreams.utils.pickle

<a id="quixstreams.utils.pickle.pickle_copier"></a>

#### pickle\_copier

```python
def pickle_copier(obj: T) -> Callable[[], T]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/utils/pickle.py#L12)

A utility function to copy objects using a "pickle" library.

On average, it's faster than "copy.deepcopy".
It accepts an object and returns a callable creating copies of this object.

**Arguments**:

- `obj`: an object to copy

<a id="quixstreams.utils.dicts"></a>

## quixstreams.utils.dicts

<a id="quixstreams.utils.dicts.dict_values"></a>

#### dict\_values

```python
def dict_values(d: object) -> List
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/utils/dicts.py#L4)

Recursively unpacks a set of nested dicts to get a flattened list of leaves,

where "leaves" are the first non-dict item.

i.e {"a": {"b": {"c": 1}, "d": 2}, "e": 3} becomes [1, 2, 3]

**Arguments**:

- `d`: initially, a dict (with potentially nested dicts)

**Returns**:

a list with all the leaves of the various contained dicts

<a id="quixstreams.utils.json"></a>

## quixstreams.utils.json

<a id="quixstreams.utils.json.dumps"></a>

#### dumps

```python
def dumps(value: Any) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/utils/json.py#L8)

Serialize to JSON using `orjson` package.

**Arguments**:

- `value`: value to serialize to JSON

**Returns**:

bytes

<a id="quixstreams.utils.json.loads"></a>

#### loads

```python
def loads(value: bytes) -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/utils/json.py#L18)

Deserialize from JSON using `orjson` package.

Main differences:
- It returns `bytes`
- It doesn't allow non-str keys in dictionaries

**Arguments**:

- `value`: value to deserialize from

**Returns**:

object

<a id="quixstreams.utils.printing"></a>

## quixstreams.utils.printing

<a id="quixstreams.types"></a>

## quixstreams.types

<a id="quixstreams.models.timestamps"></a>

## quixstreams.models.timestamps

<a id="quixstreams.models.timestamps.TimestampType"></a>

### TimestampType

```python
class TimestampType(enum.IntEnum)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/timestamps.py#L6)

<a id="quixstreams.models.timestamps.TimestampType.TIMESTAMP_NOT_AVAILABLE"></a>

#### TIMESTAMP\_NOT\_AVAILABLE

timestamps not supported by broker

<a id="quixstreams.models.timestamps.TimestampType.TIMESTAMP_CREATE_TIME"></a>

#### TIMESTAMP\_CREATE\_TIME

message creation time (or source / producer time)

<a id="quixstreams.models.timestamps.TimestampType.TIMESTAMP_LOG_APPEND_TIME"></a>

#### TIMESTAMP\_LOG\_APPEND\_TIME

broker receive time

<a id="quixstreams.models.timestamps.MessageTimestamp"></a>

### MessageTimestamp

```python
class MessageTimestamp()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/timestamps.py#L12)

Represents a timestamp of incoming Kafka message.

It is made pseudo-immutable (i.e. public attributes don't have setters), and
it should not be mutated during message processing.

<a id="quixstreams.models.timestamps.MessageTimestamp.create"></a>

#### MessageTimestamp.create

```python
@classmethod
def create(cls, timestamp_type: int, milliseconds: int) -> "MessageTimestamp"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/timestamps.py#L39)

Create a Timestamp object based on data

from `confluent_kafka.Message.timestamp()`.

If timestamp type is "TIMESTAMP_NOT_AVAILABLE", the milliseconds are set to None

**Arguments**:

- `timestamp_type`: a timestamp type represented as a number
Can be one of:
- "0" - TIMESTAMP_NOT_AVAILABLE, timestamps not supported by broker.
- "1" - TIMESTAMP_CREATE_TIME, message creation time (or source / producer time).
- "2" - TIMESTAMP_LOG_APPEND_TIME, broker receive time.
- `milliseconds`: the number of milliseconds since the epoch (UTC).

**Returns**:

Timestamp object

<a id="quixstreams.models"></a>

## quixstreams.models

<a id="quixstreams.models.messagecontext"></a>

## quixstreams.models.messagecontext

<a id="quixstreams.models.messagecontext.MessageContext"></a>

### MessageContext

```python
class MessageContext()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/messagecontext.py#L4)

An object with Kafka message properties.

It is made pseudo-immutable (i.e. public attributes don't have setters), and
it should not be mutated during message processing.

<a id="quixstreams.models.types"></a>

## quixstreams.models.types

<a id="quixstreams.models.types.RawConfluentKafkaMessageProto"></a>

### RawConfluentKafkaMessageProto

```python
class RawConfluentKafkaMessageProto(Protocol)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/types.py#L18)

An interface of `confluent_kafka.Message`.

Use it to not depend on exact implementation and simplify testing and type hints.

Instances of `confluent_kafka.Message` cannot be directly created from Python,
see https://github.com/confluentinc/confluent-kafka-python/issues/1535.

<a id="quixstreams.models.types.SuccessfulConfluentKafkaMessageProto"></a>

### SuccessfulConfluentKafkaMessageProto

```python
class SuccessfulConfluentKafkaMessageProto(Protocol)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/types.py#L51)

An interface of `confluent_kafka.Message` for successful message (messages that don't include an error)

Use it to not depend on exact implementation and simplify testing and type hints.

Instances of `confluent_kafka.Message` cannot be directly created from Python,
see https://github.com/confluentinc/confluent-kafka-python/issues/1535.

<a id="quixstreams.models.serializers.avro"></a>

## quixstreams.models.serializers.avro

<a id="quixstreams.models.serializers.avro.AvroSerializer"></a>

### AvroSerializer

```python
class AvroSerializer(Serializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/avro.py#L26)

<a id="quixstreams.models.serializers.avro.AvroSerializer.__init__"></a>

#### AvroSerializer.\_\_init\_\_

```python
def __init__(
    schema: Schema,
    strict: bool = False,
    strict_allow_default: bool = False,
    disable_tuple_notation: bool = False,
    schema_registry_client_config: Optional[SchemaRegistryClientConfig] = None,
    schema_registry_serialization_config: Optional[
        SchemaRegistrySerializationConfig] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/avro.py#L27)

Serializer that returns data in Avro format.

For more information see fastavro [schemaless_writer](https://fastavro.readthedocs.io/en/latest/writer.html#fastavro._write_py.schemaless_writer) method.

**Arguments**:

- `schema`: The avro schema.
- `strict`: If set to True, an error will be raised if records do not contain exactly the same fields that the schema states.
Default - `False`
- `strict_allow_default`: If set to True, an error will be raised if records do not contain exactly the same fields that the schema states unless it is a missing field that has a default value in the schema.
Default - `False`
- `disable_tuple_notation`: If set to True, tuples will not be treated as a special case. Therefore, using a tuple to indicate the type of a record will not work.
Default - `False`
- `schema_registry_client_config`: If provided, serialization is offloaded to Confluent's AvroSerializer.
Default - `None`
- `schema_registry_serialization_config`: Additional configuration for Confluent's AvroSerializer.
Default - `None`
>***NOTE:*** `schema_registry_client_config` must also be set.

<a id="quixstreams.models.serializers.avro.AvroDeserializer"></a>

### AvroDeserializer

```python
class AvroDeserializer(Deserializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/avro.py#L112)

<a id="quixstreams.models.serializers.avro.AvroDeserializer.__init__"></a>

#### AvroDeserializer.\_\_init\_\_

```python
def __init__(
    schema: Optional[Schema] = None,
    reader_schema: Optional[Schema] = None,
    return_record_name: bool = False,
    return_record_name_override: bool = False,
    return_named_type: bool = False,
    return_named_type_override: bool = False,
    handle_unicode_errors: str = "strict",
    schema_registry_client_config: Optional[SchemaRegistryClientConfig] = None
)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/avro.py#L113)

Deserializer that parses data from Avro.

For more information see fastavro [schemaless_reader](https://fastavro.readthedocs.io/en/latest/reader.html#fastavro._read_py.schemaless_reader) method.

**Arguments**:

- `schema`: The Avro schema.
- `reader_schema`: If the schema has changed since being written then the new schema can be given to allow for schema migration.
Default - `None`
- `return_record_name`: If true, when reading a union of records, the result will be a tuple where the first value is the name of the record and the second value is the record itself.
Default - `False`
- `return_record_name_override`: If true, this will modify the behavior of return_record_name so that the record name is only returned for unions where there is more than one record. For unions that only have one record, this option will make it so that the record is returned by itself, not a tuple with the name.
Default - `False`
- `return_named_type`: If true, when reading a union of named types, the result will be a tuple where the first value is the name of the type and the second value is the record itself NOTE: Using this option will ignore return_record_name and return_record_name_override.
Default - `False`
- `return_named_type_override`: If true, this will modify the behavior of return_named_type so that the named type is only returned for unions where there is more than one named type. For unions that only have one named type, this option will make it so that the named type is returned by itself, not a tuple with the name.
Default - `False`
- `handle_unicode_errors`: Should be set to a valid string that can be used in the errors argument of the string decode() function.
Default - `"strict"`
- `schema_registry_client_config`: If provided, deserialization is offloaded to Confluent's AvroDeserializer.
Default - `None`

<a id="quixstreams.models.serializers.schema_registry"></a>

## quixstreams.models.serializers.schema\_registry

<a id="quixstreams.models.serializers.schema_registry.SchemaRegistryClientConfig"></a>

### SchemaRegistryClientConfig

```python
class SchemaRegistryClientConfig(BaseSettings)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/schema_registry.py#L24)

Configuration required to establish the connection with a Schema Registry.

**Arguments**:

- `url`: Schema Registry URL.
- `ssl_ca_location`: Path to CA certificate file used to verify the
Schema Registry's private key.
- `ssl_key_location`: Path to the client's private key (PEM) used for
authentication.
>***NOTE:*** `ssl_certificate_location` must also be set.
- `ssl_certificate_location`: Path to the client's public key (PEM) used
for authentication.
>***NOTE:*** May be set without `ssl_key_location` if the private key is
stored within the PEM as well.
- `basic_auth_user_info`: Client HTTP credentials in the form of
`username:password`.
>***NOTE:*** By default, userinfo is extracted from the URL if present.

<a id="quixstreams.models.serializers.schema_registry.SchemaRegistrySerializationConfig"></a>

### SchemaRegistrySerializationConfig

```python
class SchemaRegistrySerializationConfig(BaseSettings)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/schema_registry.py#L50)

Configuration that instructs Serializer how to handle communication with a

Schema Registry.

**Arguments**:

- `auto_register_schemas`: If True, automatically register the configured schema
with Confluent Schema Registry if it has not previously been associated with the
relevant subject (determined via subject.name.strategy). Defaults to True.
- `normalize_schemas`: Whether to normalize schemas, which will transform schemas
to have a consistent format, including ordering properties and references.
- `use_latest_version`: Whether to use the latest subject version for serialization.
>***NOTE:*** There is no check that the latest schema is backwards compatible with the
object being serialized. Defaults to False.
- `subject_name_strategy`: Callable(SerializationContext, str) -> str
Defines how Schema Registry subject names are constructed. Standard naming
strategies are defined in the confluent_kafka.schema_registry namespace.
Defaults to topic_subject_name_strategy.
- `skip_known_types`: Whether or not to skip known types when resolving
schema dependencies. Defaults to False.
- `reference_subject_name_strategy`: Defines how Schema Registry subject names
for schema references are constructed. Defaults to reference_subject_name_strategy.
- `use_deprecated_format`: Specifies whether the Protobuf serializer should
serialize message indexes without zig-zag encoding. This option must be explicitly
configured as older and newer Protobuf producers are incompatible.
If the consumers of the topic being produced to are using confluent-kafka-python <1.8,
then this property must be set to True until all old consumers have been upgraded.

<a id="quixstreams.models.serializers"></a>

## quixstreams.models.serializers

<a id="quixstreams.models.serializers.exceptions"></a>

## quixstreams.models.serializers.exceptions

<a id="quixstreams.models.serializers.exceptions.IgnoreMessage"></a>

### IgnoreMessage

```python
class IgnoreMessage(exceptions.QuixException)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/exceptions.py#L46)

Raise this exception from Deserializer.__call__ in order to ignore the processing
of the particular message.

<a id="quixstreams.models.serializers.quix"></a>

## quixstreams.models.serializers.quix

<a id="quixstreams.models.serializers.quix.QuixDeserializer"></a>

### QuixDeserializer

```python
class QuixDeserializer(JSONDeserializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/quix.py#L76)

Handles Deserialization for any Quix-formatted topic.

Parses JSON data from either `TimeseriesData` and `EventData` (ignores the rest).

<a id="quixstreams.models.serializers.quix.QuixDeserializer.__init__"></a>

#### QuixDeserializer.\_\_init\_\_

```python
def __init__(loads: Callable[[Union[bytes, bytearray]], Any] = default_loads)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/quix.py#L83)

**Arguments**:

- `loads`: function to parse json from bytes.
Default - :py:func:`quixstreams.utils.json.loads`.

<a id="quixstreams.models.serializers.quix.QuixDeserializer.split_values"></a>

#### QuixDeserializer.split\_values

```python
@property
def split_values() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/quix.py#L100)

Each Quix message might contain data for multiple Rows.
This property informs the downstream processors about that, so they can
expect an Iterable instead of Mapping.

<a id="quixstreams.models.serializers.quix.QuixDeserializer.deserialize"></a>

#### QuixDeserializer.deserialize

```python
def deserialize(model_key: str, value: Union[List[Mapping],
                                             Mapping]) -> Iterable[Mapping]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/quix.py#L153)

Deserialization function for particular data types (Timeseries or EventData).

**Arguments**:

- `model_key`: value of "__Q_ModelKey" message header
- `value`: deserialized JSON value of the message, list or dict

**Returns**:

Iterable of dicts

<a id="quixstreams.models.serializers.quix.QuixSerializer"></a>

### QuixSerializer

```python
class QuixSerializer(JSONSerializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/quix.py#L274)

<a id="quixstreams.models.serializers.quix.QuixSerializer.__init__"></a>

#### QuixSerializer.\_\_init\_\_

```python
def __init__(as_legacy: bool = True,
             dumps: Callable[[Any], Union[str, bytes]] = default_dumps)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/quix.py#L278)

Serializer that returns data in json format.

**Arguments**:

- `as_legacy`: parse as the legacy format; Default = True
- `dumps`: a function to serialize objects to json.
Default - :py:func:`quixstreams.utils.json.dumps`

<a id="quixstreams.models.serializers.quix.QuixTimeseriesSerializer"></a>

### QuixTimeseriesSerializer

```python
class QuixTimeseriesSerializer(QuixSerializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/quix.py#L321)

Serialize data to JSON formatted according to Quix Timeseries format.

The serializable object must be dictionary, and each item must be of `str`, `int`,
`float`, `bytes` or `bytearray` type.
Otherwise, the `SerializationError` will be raised.

Input:
```python
{'a': 1, 'b': 1.1, 'c': "string", 'd': b'bytes', 'Tags': {'tag1': 'tag'}}
```

Output:
```json
{
    "Timestamps": [123123123],
    "NumericValues": {"a": [1], "b": [1.1]},
    "StringValues": {"c": ["string"]},
    "BinaryValues": {"d": ["Ynl0ZXM="]},
    "TagValues": {"tag1": ["tag"]}
}
```

<a id="quixstreams.models.serializers.quix.QuixEventsSerializer"></a>

### QuixEventsSerializer

```python
class QuixEventsSerializer(QuixSerializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/quix.py#L409)

Serialize data to JSON formatted according to Quix EventData format.
The input value is expected to be a dictionary with the following keys:
    - "Id" (type `str`, default - "")
    - "Value" (type `str`, default - ""),
    - "Tags" (type `dict`, default - {})

>***NOTE:*** All the other fields will be ignored.

Input:
```python
{
    "Id": "an_event",
    "Value": "any_string",
    "Tags": {"tag1": "tag"}}
}
```

Output:
```json
{
    "Id": "an_event",
    "Value": "any_string",
    "Tags": {"tag1": "tag"}},
    "Timestamp":1692703362840389000
}
```

<a id="quixstreams.models.serializers.simple_types"></a>

## quixstreams.models.serializers.simple\_types

<a id="quixstreams.models.serializers.simple_types.BytesDeserializer"></a>

### BytesDeserializer

```python
class BytesDeserializer(Deserializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L56)

A deserializer to bypass bytes without any changes

<a id="quixstreams.models.serializers.simple_types.BytesSerializer"></a>

### BytesSerializer

```python
class BytesSerializer(Serializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L65)

A serializer to bypass bytes without any changes

<a id="quixstreams.models.serializers.simple_types.StringDeserializer"></a>

### StringDeserializer

```python
class StringDeserializer(Deserializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L74)

<a id="quixstreams.models.serializers.simple_types.StringDeserializer.__init__"></a>

#### StringDeserializer.\_\_init\_\_

```python
def __init__(codec: str = "utf_8")
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L75)

Deserializes bytes to strings using the specified encoding.

**Arguments**:

- `codec`: string encoding
A wrapper around `confluent_kafka.serialization.StringDeserializer`.

<a id="quixstreams.models.serializers.simple_types.IntegerDeserializer"></a>

### IntegerDeserializer

```python
class IntegerDeserializer(Deserializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L93)

Deserializes bytes to integers.

A wrapper around `confluent_kafka.serialization.IntegerDeserializer`.

<a id="quixstreams.models.serializers.simple_types.DoubleDeserializer"></a>

### DoubleDeserializer

```python
class DoubleDeserializer(Deserializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L111)

Deserializes float to IEEE 764 binary64.

A wrapper around `confluent_kafka.serialization.DoubleDeserializer`.

<a id="quixstreams.models.serializers.simple_types.StringSerializer"></a>

### StringSerializer

```python
class StringSerializer(Serializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L129)

<a id="quixstreams.models.serializers.simple_types.StringSerializer.__init__"></a>

#### StringSerializer.\_\_init\_\_

```python
def __init__(codec: str = "utf_8")
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L130)

Serializes strings to bytes using the specified encoding.

**Arguments**:

- `codec`: string encoding

<a id="quixstreams.models.serializers.simple_types.IntegerSerializer"></a>

### IntegerSerializer

```python
class IntegerSerializer(Serializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L142)

Serializes integers to bytes

<a id="quixstreams.models.serializers.simple_types.DoubleSerializer"></a>

### DoubleSerializer

```python
class DoubleSerializer(Serializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/simple_types.py#L155)

Serializes floats to bytes

<a id="quixstreams.models.serializers.protobuf"></a>

## quixstreams.models.serializers.protobuf

<a id="quixstreams.models.serializers.protobuf.ProtobufSerializer"></a>

### ProtobufSerializer

```python
class ProtobufSerializer(Serializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/protobuf.py#L24)

<a id="quixstreams.models.serializers.protobuf.ProtobufSerializer.__init__"></a>

#### ProtobufSerializer.\_\_init\_\_

```python
def __init__(
    msg_type: Type[Message],
    deterministic: bool = False,
    ignore_unknown_fields: bool = False,
    schema_registry_client_config: Optional[SchemaRegistryClientConfig] = None,
    schema_registry_serialization_config: Optional[
        SchemaRegistrySerializationConfig] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/protobuf.py#L25)

Serializer that returns data in protobuf format.

Serialisation from a python dictionary can have a significant performance impact. An alternative is to pass the serializer an object of the `msg_type` class.

**Arguments**:

- `msg_type`: protobuf message class.
- `deterministic`: If true, requests deterministic serialization of the protobuf, with predictable ordering of map keys
Default - `False`
- `ignore_unknown_fields`: If True, do not raise errors for unknown fields.
Default - `False`
- `schema_registry_client_config`: If provided, serialization is offloaded to Confluent's ProtobufSerializer.
Default - `None`
- `schema_registry_serialization_config`: Additional configuration for Confluent's ProtobufSerializer.
Default - `None`
>***NOTE:*** `schema_registry_client_config` must also be set.

<a id="quixstreams.models.serializers.protobuf.ProtobufDeserializer"></a>

### ProtobufDeserializer

```python
class ProtobufDeserializer(Deserializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/protobuf.py#L110)

<a id="quixstreams.models.serializers.protobuf.ProtobufDeserializer.__init__"></a>

#### ProtobufDeserializer.\_\_init\_\_

```python
def __init__(
    msg_type: Type[Message],
    use_integers_for_enums: bool = False,
    preserving_proto_field_name: bool = False,
    to_dict: bool = True,
    schema_registry_client_config: Optional[SchemaRegistryClientConfig] = None,
    schema_registry_serialization_config: Optional[
        SchemaRegistrySerializationConfig] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/protobuf.py#L111)

Deserializer that parses protobuf data into a dictionary suitable for a StreamingDataframe.

Deserialisation to a python dictionary can have a significant performance impact. You can disable this behavior using `to_dict`, in that case the protobuf message will be used as the StreamingDataframe row value.

**Arguments**:

- `msg_type`: protobuf message class.
- `use_integers_for_enums`: If true, use integers instead of enum names.
Default - `False`
- `preserving_proto_field_name`: If True, use the original proto field names as
defined in the .proto file. If False, convert the field names to
lowerCamelCase.
Default - `False`
- `to_dict`: If false, return the protobuf message instead of a dict.
Default - `True`
- `schema_registry_client_config`: If provided, deserialization is offloaded to Confluent's ProtobufDeserializer.
Default - `None`
- `schema_registry_serialization_config`: Additional configuration for Confluent's ProtobufDeserializer.
Default - `None`
>***NOTE:*** `schema_registry_client_config` must also be set.

<a id="quixstreams.models.serializers.ma_streaming_open_data"></a>

## quixstreams.models.serializers.ma\_streaming\_open\_data

Deprecated alias of :mod:`quixstreams.models.serializers.fia_open_data`.

<a id="quixstreams.models.serializers.json"></a>

## quixstreams.models.serializers.json

<a id="quixstreams.models.serializers.json.JSONSerializer"></a>

### JSONSerializer

```python
class JSONSerializer(Serializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/json.py#L34)

<a id="quixstreams.models.serializers.json.JSONSerializer.__init__"></a>

#### JSONSerializer.\_\_init\_\_

```python
def __init__(
    dumps: Callable[[Any], Union[str, bytes]] = default_dumps,
    schema: Optional[Mapping] = None,
    validator: Optional["_Validator"] = None,
    schema_registry_client_config: Optional[SchemaRegistryClientConfig] = None,
    schema_registry_serialization_config: Optional[
        SchemaRegistrySerializationConfig] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/json.py#L35)

Serializer that returns data in json format.

**Arguments**:

- `dumps`: a function to serialize objects to json.
Default - :py:func:`quixstreams.utils.json.dumps`
- `schema`: A schema used to validate the data using [`jsonschema.Draft202012Validator`](https://python-jsonschema.readthedocs.io/en/stable/api/jsonschema/validators/`jsonschema.validators.Draft202012Validator`).
Default - `None`
- `validator`: A jsonschema validator used to validate the data. Takes precedences over the schema.
Default - `None`
- `schema_registry_client_config`: If provided, serialization is offloaded to Confluent's JSONSerializer.
Default - `None`
- `schema_registry_serialization_config`: Additional configuration for Confluent's JSONSerializer.
Default - `None`
>***NOTE:*** `schema_registry_client_config` must also be set.

<a id="quixstreams.models.serializers.json.JSONDeserializer"></a>

### JSONDeserializer

```python
class JSONDeserializer(Deserializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/json.py#L121)

<a id="quixstreams.models.serializers.json.JSONDeserializer.__init__"></a>

#### JSONDeserializer.\_\_init\_\_

```python
def __init__(
    loads: Callable[[Union[bytes, bytearray]], Any] = default_loads,
    schema: Optional[Mapping] = None,
    validator: Optional["_Validator"] = None,
    schema_registry_client_config: Optional[SchemaRegistryClientConfig] = None
)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/json.py#L122)

Deserializer that parses data from JSON

**Arguments**:

- `loads`: function to parse json from bytes.
Default - :py:func:`quixstreams.utils.json.loads`.
- `schema`: A schema used to validate the data using [`jsonschema.Draft202012Validator`](https://python-jsonschema.readthedocs.io/en/stable/api/jsonschema/validators/`jsonschema.validators.Draft202012Validator`).
Default - `None`
- `validator`: A jsonschema validator used to validate the data. Takes precedences over the schema.
Default - `None`
- `schema_registry_client_config`: If provided, deserialization is offloaded to Confluent's JSONDeserializer.
Default - `None`

<a id="quixstreams.models.serializers.base"></a>

## quixstreams.models.serializers.base

<a id="quixstreams.models.serializers.base.SerializationContext"></a>

### SerializationContext

```python
class SerializationContext(_SerializationContext)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/base.py#L24)

Provides additional context for message serialization/deserialization.

Every `Serializer` and `Deserializer` receives an instance of `SerializationContext`

<a id="quixstreams.models.serializers.base.Deserializer"></a>

### Deserializer

```python
class Deserializer(abc.ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/base.py#L44)

<a id="quixstreams.models.serializers.base.Deserializer.__init__"></a>

#### Deserializer.\_\_init\_\_

```python
def __init__(*args, **kwargs)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/base.py#L45)

A base class for all Deserializers

<a id="quixstreams.models.serializers.base.Deserializer.split_values"></a>

#### Deserializer.split\_values

```python
@property
def split_values() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/base.py#L51)

Return True if the deserialized message should be considered as Iterable
and each item in it should be processed as a separate message.

<a id="quixstreams.models.serializers.base.Serializer"></a>

### Serializer

```python
class Serializer(abc.ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/base.py#L62)

A base class for all Serializers

<a id="quixstreams.models.serializers.base.Serializer.extra_headers"></a>

#### Serializer.extra\_headers

```python
@property
def extra_headers() -> HeadersMapping
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/base.py#L68)

Informs producer to set additional headers

for the message it will be serializing

Must return a dictionary with headers.
Keys must be strings, and values must be strings, bytes or None.

**Returns**:

dict with headers

<a id="quixstreams.models.serializers.fia_open_data.deserializer"></a>

## quixstreams.models.serializers.fia\_open\_data.deserializer

``FIAOpenDataDeserializer``, the built-in FIA Open Data decoder.

Parses the outer ``ma.streaming.open_data.v1.Packet`` envelope, decodes the
inner payload named by ``Packet.type``, and returns either flat sample rows or
one tagged-union record per packet. See
``docs/advanced/fia-open-data.md``.

<a id="quixstreams.models.serializers.fia_open_data.deserializer.FIAOpenDataDeserializer"></a>

### FIAOpenDataDeserializer

```python
class FIAOpenDataDeserializer(ProtobufDeserializer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/fia_open_data/deserializer.py#L46)

Deserializer for **FIA Open Data** wire packets.

The wire protocol is Motion Applied's MA Streaming Open Data v1.

Parses the outer ``Packet`` envelope and the inner payload named by
``Packet.type`` in one call. Every call returns a list, and Quix Streams
processes each item as its own row: one flat row per sample for
``PeriodicData``, ``SynchroData`` and ``RowData``, or one tagged-union
record per packet (see ``filter`` and ``build_table``).

**Example**:

  
  .. code-block:: python
  
  from quixstreams import Application
  from quixstreams.models.serializers.fia_open_data import (
  FIAOpenDataDeserializer,
  )
  
  app = Application(...)
  topic = app.topic(
  name="telemetry-input",
  value_deserializer=FIAOpenDataDeserializer(
- `filter={"types"` - ["PeriodicData", "NewSession"]},
  ),
  key_deserializer="str",
  )
  
  .. code-block:: python
  
  # one PeriodicData packet -> one flat row per sample
- `[{"packet_type"` - "PeriodicData", "timestamp": 1715000000,
- `"name"` - "vCar", "value": 312.4, "validity": "DATA_STATUS_VALID"},
- `{"packet_type"` - "PeriodicData", "timestamp": 1715000010,
- `"name"` - "vCar", "value": 313.1, "validity": "DATA_STATUS_VALID"}]
  # one NewSession packet -> one tagged-union record
- `[{"NewSession"` - {"session_key": "s1", "is_essential": True,
- `"content"` - {"data_source": "ecu1",
- `"topic_partition_offsets"` - {}},
- `"id"` - "0"}}]
  
  Parameter names come from the packet's inline
  ``data_format.parameter_identifiers``, or, for a packet that carries only
  a ``data_format_identifier``, from ``DataFormatDefinition`` packets.
  Definitions are written once, to the essentials topic and to partition 0
  of the data topic, so identifier-form feeds need ``definitions_topic`` and
- ```consumer``` - an unknown identifier then reads that topic from where the
  previous read stopped until the identifier appears or a poll times out.
  An identifier that is still unknown raises ``KeyError``.

<a id="quixstreams.models.serializers.fia_open_data.deserializer.FIAOpenDataDeserializer.protocol_version"></a>

#### protocol\_version

Mirrors the ``v1`` of the bundled schema's ``ma.streaming.open_data.v1``.

<a id="quixstreams.models.serializers.fia_open_data.deserializer.FIAOpenDataDeserializer.SUPPORTED_TABLE_COLUMNS"></a>

#### SUPPORTED\_TABLE\_COLUMNS

Columns supported by the ``build_table`` projection.
``parameter_identifier`` is the resolved parameter name; ``timestamp``,
``value`` and ``status`` come from each sample; ``session_key``,
``packet_type`` and ``is_essential`` come from the envelope.

<a id="quixstreams.models.serializers.fia_open_data.deserializer.FIAOpenDataDeserializer.DEFAULT_BUILD_TABLE"></a>

#### DEFAULT\_BUILD\_TABLE

Projection used when ``build_table`` is omitted.

<a id="quixstreams.models.serializers.fia_open_data.deserializer.FIAOpenDataDeserializer.__init__"></a>

#### FIAOpenDataDeserializer.\_\_init\_\_

```python
def __init__(*,
             decode_content: bool = True,
             extra_content_types: Optional[Mapping[str, type[Message]]] = None,
             use_integers_for_enums: bool = False,
             build_table: Any = _USE_DEFAULT_BUILD_TABLE,
             filter: Optional[Mapping[str, Sequence[str]]] = None,
             definitions_topic: Optional[str] = None,
             consumer: Optional[Consumer] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/fia_open_data/deserializer.py#L124)

Construct a new FIA Open Data deserializer.

**Arguments**:

- `decode_content`: If True (default), parse the inner payload. If
False, ``content`` stays the Stage-1 base64 string and every
packet becomes a tagged-union record.
- `extra_content_types`: Optional mapping from ``Packet.type`` to
a protobuf ``Message`` class, for private OEM extensions.
Built-in entries take precedence on key collision; subclass and
rebind ``_content_types`` for the opposite.
- `use_integers_for_enums`: Emit enums as integers instead of
names, in tagged-union records and in the projected ``status``
column.
- `build_table`: Column projection for sample packets; each sample
becomes one row. Either a **list** of
:attr:`SUPPORTED_TABLE_COLUMNS` names, or a **dict** mapping each
output column to a list of candidate source fields, resolved at
construction to the first entry found in
:attr:`SUPPORTED_TABLE_COLUMNS`. ``build_table=None`` gives one
tagged-union record per packet, sample packets included, with
parameter names unresolved: ``content["data_format"]`` stays as
on the wire.
- `filter`: Optional mapping with two optional keys: ``"types"``,
the ``Packet.type`` strings to keep, and ``"signals"``, the
parameter names to keep inside sample packets. ``filter={}`` is
a no-op alias for ``filter=None``.

**Output.** Every call returns a list:

* With ``build_table`` set and ``decode_content=True`` (the
  defaults), a sample packet gives one flat row per sample,
  limited by ``signals``; any other packet gives ``[]`` when
  ``filter`` is unset, else one tagged-union record.
* With ``build_table=None`` or ``decode_content=False``, every
  packet gives one tagged-union record.
* A packet whose type is not in ``filter["types"]`` gives ``[]``.

A tagged-union record is ``{<Packet.type>: <envelope>}``; the
envelope holds ``session_key``, ``is_essential``, ``content``
and ``id``.

**Validation errors raised at construction:**

* ``TypeError`` if ``filter`` is not a mapping.
* ``ValueError`` for empty lists, unknown mapping keys
  (e.g. ``"signal"`` typo), unknown packet-type strings,
  ``signals`` set with ``build_table=None``, or ``signals``
  set with ``decode_content=False``, and for a ``build_table``
  with unsupported columns.
- `definitions_topic`: Full broker-side name of the data source's
essentials topic, as named by the MA Stream API server
(``<prefix>Essentials.<datasource>``). It is not passed through
``app.topic()``. Used together with ``consumer``.
- `consumer`: A ``quixstreams.kafka.Consumer`` created with
``app.get_consumer(auto_commit_enable=False)``. The deserializer
only ``assign()``s and ``poll()``s it, and never commits or
closes it.

<a id="quixstreams.models.serializers.fia_open_data.deserializer.FIAOpenDataDeserializer.split_values"></a>

#### FIAOpenDataDeserializer.split\_values

```python
@property
def split_values() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/fia_open_data/deserializer.py#L258)

Each item of the returned list is processed as its own row.

<a id="quixstreams.models.serializers.fia_open_data.proto"></a>

## quixstreams.models.serializers.fia\_open\_data.proto

Vendored schema source for MA Streaming Open Data v1.

The ``open_data.proto`` file in this directory is the canonical schema
fetched from `MA.DataPlatforms.Protocol`_ (Apache-2.0, Motion Applied Ltd.).
It is committed for traceability and as the input to ``regenerate.py``.
Schema licence: ``LICENSES/LICENSE.ma-dataplatforms-protocol``.

Source: `open_data.proto`_ at upstream commit ``34881082`` (2026-01-26),
fetched 2026-10-15.

End users do **not** need this file at runtime — the deserializer uses
the generated ``open_data_pb2.py`` one level up.

.. _MA.DataPlatforms.Protocol:
   https://github.com/Software-Products/MA.DataPlatforms.Protocol
.. _open_data.proto:
   https://github.com/Software-Products/MA.DataPlatforms.Protocol/blob/main/proto/ma/streaming/open_data/v1/open_data.proto

<a id="quixstreams.models.serializers.fia_open_data.sample_iter"></a>

## quixstreams.models.serializers.fia\_open\_data.sample\_iter

Sample iterators for :class:`FIAOpenDataDeserializer` row projection.

Each iterator walks a parsed ``PeriodicDataPacket``, ``SynchroDataPacket`` or
``RowDataPacket`` and yields ``(parameter_name, timestamp, value, status)``
tuples, where ``status`` is the raw ``DataStatus`` integer.

``names`` holds the parameter name of each column (Periodic / Synchro) or of
each sample position within a row (RowData), in wire order. ``signals`` is an
optional allowlist of names; columns or sample positions whose name is not in
it are skipped.

<a id="quixstreams.models.serializers.fia_open_data.sample_iter.iter_periodic_proto"></a>

#### iter\_periodic\_proto

```python
def iter_periodic_proto(
    packet: Any,
    names: Sequence[str],
    signals: Optional[frozenset[str]] = None
) -> Iterator[tuple[str, int, Any, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/fia_open_data/sample_iter.py#L27)

Yield one tuple per sample; timestamps are ``start_time + i * interval``.

<a id="quixstreams.models.serializers.fia_open_data.sample_iter.iter_synchro_proto"></a>

#### iter\_synchro\_proto

```python
def iter_synchro_proto(
    packet: Any,
    names: Sequence[str],
    signals: Optional[frozenset[str]] = None
) -> Iterator[tuple[str, int, Any, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/fia_open_data/sample_iter.py#L45)

Yield one tuple per sample; timestamps are ``start_time`` plus the
cumulative ``intervals``.

<a id="quixstreams.models.serializers.fia_open_data.sample_iter.iter_row_proto"></a>

#### iter\_row\_proto

```python
def iter_row_proto(
    packet: Any,
    names: Sequence[str],
    signals: Optional[frozenset[str]] = None
) -> Iterator[tuple[str, int, Any, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/fia_open_data/sample_iter.py#L67)

Yield one tuple per sample; the samples of row ``i`` share
``timestamps[i]``.

<a id="quixstreams.models.serializers.fia_open_data.content_types"></a>

## quixstreams.models.serializers.fia\_open\_data.content\_types

Mapping from ``Packet.type`` string to the matching MA payload class.

The outer envelope ``ma.streaming.open_data.v1.Packet`` carries the actual
payload as ``content`` bytes. The deserializer picks the right protobuf
message class to parse those bytes based on the ``type`` discriminator
string.

Names here mirror what is observed on the wire (e.g. ``"RawCANData"``,
``"StreamStarted"``) — they are the message-name suffix without the
trailing ``Packet`` token. ``SystemStatus`` is the lone exception: the
matching class is named ``SystemStatusMessage``, not ``SystemStatusPacket``.

<a id="quixstreams.models.serializers.fia_open_data"></a>

## quixstreams.models.serializers.fia\_open\_data

FIA Open Data deserializer package.

Exports :class:`FIAOpenDataDeserializer`, a ``ProtobufDeserializer``
subclass that decodes both the outer ``Packet`` envelope and the inner
typed payload in one call.

The ``__protocol_version__`` constant matches the ``v1`` suffix of the
bundled schema's protobuf package (``ma.streaming.open_data.v1``).

<a id="quixstreams.models.serializers.fia_open_data.regenerate"></a>

## quixstreams.models.serializers.fia\_open\_data.regenerate

Regenerate ``open_data_pb2.py`` from ``proto/open_data.proto``.

Developer-only helper. Not invoked at install time. Run after bumping the
bundled schema to a new MA Streaming Open Data revision.

Requirements
------------

- ``grpcio-tools==1.66.2``, which bundles protoc 27.2 and writes the
  ``# Protobuf Python Version: 5.27.2`` marker.
- That marker must equal the floor of the ``protobuf`` extra in
  ``pyproject.toml`` (``protobuf>=5.27.2``). Newer gencode refuses to import
  on older runtimes.

Usage
-----

From the repo root, in a virtualenv that holds only ``grpcio-tools``::

    python -m pip install grpcio-tools==1.66.2
    python quixstreams/models/serializers/fia_open_data/regenerate.py

Run the script by file path. ``python -m`` imports the package, which loads
the committed ``open_data_pb2.py`` under the virtualenv's protobuf runtime.

The generated ``open_data_pb2.py`` is committed alongside this script so
end-users (``pip install quixstreams``) do not need a protoc toolchain.

<a id="quixstreams.models.serializers.fia_open_data.filter"></a>

## quixstreams.models.serializers.fia\_open\_data.filter

Filter resolution for :class:`FIAOpenDataDeserializer`.

The deserializer accepts a single ``filter`` mapping that can express
two allowlists: packet ``types`` and signal names. This module
validates it and builds the immutable record the deserializer consults
at runtime.

See the "Filtering" section of ``docs/advanced/fia-open-data.md``
for the user-facing semantics of both allowlists.

<a id="quixstreams.models.serializers.fia_open_data.filter.ResolvedFilter"></a>

### ResolvedFilter

```python
@dataclass(frozen=True)
class ResolvedFilter()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/fia_open_data/filter.py#L26)

Immutable resolved filter consulted by the deserializer.

``None`` on either attribute means "no constraint on this axis".
When both are ``None`` no filtering applies, as with ``filter=None``.

<a id="quixstreams.models.serializers.fia_open_data.filter.ResolvedFilter.is_active"></a>

#### ResolvedFilter.is\_active

```python
@property
def is_active() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/fia_open_data/filter.py#L37)

True when any filter axis is set.

<a id="quixstreams.models.serializers.fia_open_data.filter.resolve_filter"></a>

#### resolve\_filter

```python
def resolve_filter(filter_arg: Optional[Mapping[str, Iterable[str]]],
                   known_packet_types: Iterable[str], *, decode_content: bool,
                   build_table_active: bool) -> ResolvedFilter
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/serializers/fia_open_data/filter.py#L64)

Validate ``filter_arg`` and return a :class:`ResolvedFilter`.

**Arguments**:

- `filter_arg`: The constructor argument from the user.
- `known_packet_types`: All packet-type strings the deserializer
can decode (built-ins merged with ``extra_content_types``). Used
to reject typos in ``filter["types"]`` at construction.
- `decode_content`: ``False`` means signal filtering is
impossible (inner payload is never parsed) and we must reject
``filter["signals"]``.
- `build_table_active`: ``True`` when the deserializer will emit
projected rows (fast path). Signal filtering only makes sense
    when rows are being built, so we reject ``filter["signals"]``
    when this is ``False``.

Raises ``TypeError`` for non-mapping input. Raises ``ValueError``
for empty lists, unknown keys, unknown packet types, and the two
cross-validation failures. Unknown signal names are accepted —
signal names are runtime data.

<a id="quixstreams.models.serializers.fia_open_data.open_data_pb2"></a>

## quixstreams.models.serializers.fia\_open\_data.open\_data\_pb2

Generated protocol buffer code.

<a id="quixstreams.models.messages"></a>

## quixstreams.models.messages

<a id="quixstreams.models.rows"></a>

## quixstreams.models.rows

<a id="quixstreams.models.topics"></a>

## quixstreams.models.topics

<a id="quixstreams.models.topics.admin"></a>

## quixstreams.models.topics.admin

<a id="quixstreams.models.topics.admin.TopicAdmin"></a>

### TopicAdmin

```python
class TopicAdmin()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/admin.py#L31)

For performing "admin"-level operations on a Kafka cluster, mostly around topics.

Primarily used to create and inspect topic configurations.

<a id="quixstreams.models.topics.admin.TopicAdmin.__init__"></a>

#### TopicAdmin.\_\_init\_\_

```python
def __init__(broker_address: Union[str, ConnectionConfig],
             logger: logging.Logger = logger,
             extra_config: Optional[Mapping] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/admin.py#L38)

**Arguments**:

- `broker_address`: Connection settings for Kafka.
Accepts string with Kafka broker host and port formatted as `<host>:<port>`,
or a ConnectionConfig object if authentication is required.
- `logger`: a Logger instance to attach librdkafka logging to
- `extra_config`: optional configs (generally accepts producer configs)

<a id="quixstreams.models.topics.admin.TopicAdmin.list_topics"></a>

#### TopicAdmin.list\_topics

```python
def list_topics(timeout: float = -1) -> Dict[str, ConfluentTopicMetadata]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/admin.py#L70)

Get a list of topics and their metadata from a Kafka cluster

**Arguments**:

- `timeout`: response timeout (seconds); Default infinite (-1)

**Returns**:

a dict of topic names and their metadata objects

<a id="quixstreams.models.topics.admin.TopicAdmin.inspect_topics"></a>

#### TopicAdmin.inspect\_topics

```python
def inspect_topics(topic_names: List[str],
                   timeout: float = 30) -> Dict[str, Optional[TopicConfig]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/admin.py#L81)

A simplified way of getting the topic configurations of the provided topics

from the cluster (if they exist).

**Arguments**:

- `topic_names`: a list of topic names
- `timeout`: response timeout (seconds)
>***NOTE***: `timeout` must be >0 here (expects non-neg, and 0 != inf).

**Returns**:

a dict with topic names and their respective `TopicConfig`

<a id="quixstreams.models.topics.admin.TopicAdmin.create_topics"></a>

#### TopicAdmin.create\_topics

```python
def create_topics(topics: List[Topic],
                  timeout: float = 30,
                  finalize_timeout: float = 60)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/admin.py#L185)

Create the given list of topics and confirm they are ready.

Also raises an exception with detailed printout should the creation
fail (it ignores issues for a topic already existing).

**Arguments**:

- `topics`: a list of `Topic`
- `timeout`: creation acknowledge timeout (seconds)
- `finalize_timeout`: topic finalization timeout (seconds)
>***NOTE***: `timeout` must be >0 here (expects non-neg, and 0 != inf).

<a id="quixstreams.models.topics.utils"></a>

## quixstreams.models.topics.utils

<a id="quixstreams.models.topics.utils.merge_headers"></a>

#### merge\_headers

```python
def merge_headers(original: KafkaHeaders,
                  other: HeadersMapping) -> HeadersTuples
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/utils.py#L13)

Merge two sets of Kafka message headers, overwriting headers in "origin"

by the values from "other".

**Arguments**:

- `original`: original headers as a list of (key, value) tuples.
- `other`: headers to merge as a dictionary.

**Returns**:

a list of (key, value) tuples.

<a id="quixstreams.models.topics.topic"></a>

## quixstreams.models.topics.topic

<a id="quixstreams.models.topics.topic.TopicConfig"></a>

### TopicConfig

```python
@dataclasses.dataclass(eq=True, frozen=True)
class TopicConfig()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/topic.py#L41)

Represents all kafka-level configuration for a kafka topic.

Generally used by Topic and any topic creation procedures.

<a id="quixstreams.models.topics.topic.Topic"></a>

### Topic

```python
class Topic()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/topic.py#L98)

A definition of a Kafka topic.

Typically created with an `app = quixstreams.app.Application()` instance via
`app.topic()`, and used by `quixstreams.dataframe.StreamingDataFrame`
instance.

<a id="quixstreams.models.topics.topic.Topic.__init__"></a>

#### Topic.\_\_init\_\_

```python
def __init__(name: str,
             topic_type: TopicType = TopicType.REGULAR,
             create_config: Optional[TopicConfig] = None,
             value_deserializer: DeserializerType = "json",
             key_deserializer: DeserializerType = "bytes",
             value_serializer: SerializerType = "json",
             key_serializer: SerializerType = "bytes",
             timestamp_extractor: Optional[TimestampExtractor] = None,
             quix_name: str = "")
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/topic.py#L107)

**Arguments**:

- `name`: topic name
- `topic_type`: a type of the topic, can be one of:
- `TopicType.REGULAR` - the regular input and output topics
- `TopicType.REPARTITION` - a repartition topic used for re-keying the data
- `TopicType.CHANGELOG` - a changelog topic to back up the state stores.

Default - `TopicType.REGULAR`.
- `create_config`: a `TopicConfig` to create a new topic if it does not exist
- `value_deserializer`: a deserializer type for values
- `key_deserializer`: a deserializer type for keys
- `value_serializer`: a serializer type for values
- `key_serializer`: a serializer type for keys
- `timestamp_extractor`: a callable that returns a timestamp in
milliseconds from a deserialized message.
- `quix_name`: a name of the topic in the Quix Cloud.
It is set only by `QuixTopicManager`.

<a id="quixstreams.models.topics.topic.Topic.create_config"></a>

#### Topic.create\_config

```python
@property
def create_config() -> Optional[TopicConfig]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/topic.py#L167)

A config to create the topic

<a id="quixstreams.models.topics.topic.Topic.broker_config"></a>

#### Topic.broker\_config

```python
@property
def broker_config() -> TopicConfig
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/topic.py#L178)

A topic config obtained from the Kafka broker

<a id="quixstreams.models.topics.topic.Topic.row_serialize"></a>

#### Topic.row\_serialize

```python
def row_serialize(row: Row, key: Any) -> KafkaMessage
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/topic.py#L204)

Serialize Row to a Kafka message structure

**Arguments**:

- `row`: Row to serialize
- `key`: message key to serialize

**Returns**:

KafkaMessage object with serialized values

<a id="quixstreams.models.topics.topic.Topic.row_deserialize"></a>

#### Topic.row\_deserialize

```python
def row_deserialize(
    message: SuccessfulConfluentKafkaMessageProto
) -> Union[Row, List[Row], None]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/topic.py#L235)

Deserialize incoming Kafka message to a Row.

**Arguments**:

- `message`: an object with interface of `confluent_kafka.Message`

**Returns**:

Row, list of Rows or None if the message is ignored.

<a id="quixstreams.models.topics.exceptions"></a>

## quixstreams.models.topics.exceptions

<a id="quixstreams.models.topics.manager"></a>

## quixstreams.models.topics.manager

<a id="quixstreams.models.topics.manager.TopicManager"></a>

### TopicManager

```python
class TopicManager()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L22)

The source of all topic management for a Quix Streams Application.

Intended only for internal use by Application.

To create a Topic, use Application.topic() or generate them directly.

<a id="quixstreams.models.topics.manager.TopicManager.__init__"></a>

#### TopicManager.\_\_init\_\_

```python
def __init__(topic_admin: TopicAdmin,
             consumer_group: str,
             timeout: float = 30,
             create_timeout: float = 60,
             auto_create_topics: bool = True)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L45)

**Arguments**:

- `topic_admin`: an `Admin` instance (required for some functionality)
- `consumer_group`: the consumer group (of the `Application`)
- `timeout`: response timeout (seconds)
- `create_timeout`: timeout for topic creation

<a id="quixstreams.models.topics.manager.TopicManager.changelog_topics"></a>

#### TopicManager.changelog\_topics

```python
@property
def changelog_topics() -> Dict[Optional[str], Dict[str, Topic]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L77)

Note: `Topic`s are the changelogs.

returns: the changelog topic dict, {topic_name: {suffix: Topic}}

<a id="quixstreams.models.topics.manager.TopicManager.changelog_topics_list"></a>

#### TopicManager.changelog\_topics\_list

```python
@property
def changelog_topics_list() -> List[Topic]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L86)

Returns a list of changelog topics

returns: the changelog topic dict, {topic_name: {suffix: Topic}}

<a id="quixstreams.models.topics.manager.TopicManager.non_changelog_topics"></a>

#### TopicManager.non\_changelog\_topics

```python
@property
def non_changelog_topics() -> Dict[str, Topic]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L95)

Returns a dict with normal and repartition topics

<a id="quixstreams.models.topics.manager.TopicManager.all_topics"></a>

#### TopicManager.all\_topics

```python
@property
def all_topics() -> Dict[str, Topic]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L102)

Every registered topic name mapped to its respective `Topic`.

returns: full topic dict, {topic_name: Topic}

<a id="quixstreams.models.topics.manager.TopicManager.topic_config"></a>

#### TopicManager.topic\_config

```python
def topic_config(num_partitions: Optional[int] = None,
                 replication_factor: Optional[int] = None,
                 extra_config: Optional[dict] = None) -> TopicConfig
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L115)

Convenience method for generating a `TopicConfig` with default settings

**Arguments**:

- `num_partitions`: the number of topic partitions
- `replication_factor`: the topic replication factor
- `extra_config`: other optional configuration settings

**Returns**:

a TopicConfig object

<a id="quixstreams.models.topics.manager.TopicManager.topic"></a>

#### TopicManager.topic

```python
def topic(name: str,
          value_deserializer: DeserializerType = "json",
          key_deserializer: DeserializerType = "bytes",
          value_serializer: SerializerType = "json",
          key_serializer: SerializerType = "bytes",
          create_config: Optional[TopicConfig] = None,
          timestamp_extractor: Optional[TimestampExtractor] = None) -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L137)

A convenience method for generating a `Topic`. Will use default config options

as dictated by the TopicManager.

**Arguments**:

- `name`: topic name
- `value_deserializer`: a deserializer type for values
- `key_deserializer`: a deserializer type for keys
- `value_serializer`: a serializer type for values
- `key_serializer`: a serializer type for keys
- `create_config`: optional topic configurations (for creation/validation)
- `timestamp_extractor`: a callable that returns a timestamp in
milliseconds from a deserialized message.

**Returns**:

Topic object with creation configs

<a id="quixstreams.models.topics.manager.TopicManager.register"></a>

#### TopicManager.register

```python
def register(topic: Topic) -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L184)

Register an already generated :class:`quixstreams.models.topics.Topic` to the topic manager.

The topic name and config can be updated by the topic manager.

**Arguments**:

- `topic`: The topic to register

<a id="quixstreams.models.topics.manager.TopicManager.repartition_topic"></a>

#### TopicManager.repartition\_topic

```python
def repartition_topic(operation: str,
                      stream_id: str,
                      config: TopicConfig,
                      value_deserializer: DeserializerType = "json",
                      key_deserializer: DeserializerType = "json",
                      value_serializer: SerializerType = "json",
                      key_serializer: SerializerType = "json") -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L203)

Create an internal repartition topic.

**Arguments**:

- `operation`: name of the GroupBy operation (column name or user-defined).
- `stream_id`: stream id.
- `config`: a config for the repartition topic.
- `value_deserializer`: a deserializer type for values; default - JSON
- `key_deserializer`: a deserializer type for keys; default - JSON
- `value_serializer`: a serializer type for values; default - JSON
- `key_serializer`: a serializer type for keys; default - JSON

**Returns**:

`Topic` object (which is also stored on the TopicManager)

<a id="quixstreams.models.topics.manager.TopicManager.changelog_topic"></a>

#### TopicManager.changelog\_topic

```python
def changelog_topic(stream_id: Optional[str], store_name: str,
                    config: TopicConfig) -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L240)

Create and register a changelog topic for the given "stream_id" and store name.

If the topic already exists, validate that the partition count
is the same as requested.

In general, users should NOT need this; an Application knows when/how to
generate changelog topics. To turn off changelogs, init an Application with
"use_changelog_topics"=`False`.

**Arguments**:

- `stream_id`: stream id
- `store_name`: name of the store this changelog belongs to
(default, rolling10s, etc.)
- `config`: the changelog topic configuration

**Returns**:

`Topic` object (which is also stored on the TopicManager)

<a id="quixstreams.models.topics.manager.TopicManager.derive_topic_config"></a>

#### TopicManager.derive\_topic\_config

```python
@classmethod
def derive_topic_config(cls, topics: Iterable[Topic]) -> TopicConfig
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L288)

Derive a topic config based on one or more input Topic configs.
To be used for generating the internal changelogs and repartition topics.

This method expects that Topics contain "retention.ms" and "retention.bytes"
config values.

Multiple topics are expected for merged and joins streams.

<a id="quixstreams.models.topics.manager.TopicManager.stream_id_from_topics"></a>

#### TopicManager.stream\_id\_from\_topics

```python
def stream_id_from_topics(topics: Sequence[Topic]) -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/models/topics/manager.py#L352)

Generate a stream_id by combining names of the provided topics.

<a id="quixstreams.state.rocksdb.windowed.store"></a>

## quixstreams.state.rocksdb.windowed.store

<a id="quixstreams.state.rocksdb.windowed.store.WindowedRocksDBStore"></a>

### WindowedRocksDBStore

```python
class WindowedRocksDBStore(RocksDBStore)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/store.py#L11)

RocksDB-based windowed state store.

It keeps track of individual store partitions and provides access to the
partitions' transactions.

<a id="quixstreams.state.rocksdb.windowed.store.WindowedRocksDBStore.__init__"></a>

#### WindowedRocksDBStore.\_\_init\_\_

```python
def __init__(
        name: str,
        stream_id: str,
        base_dir: str,
        changelog_producer_factory: Optional[ChangelogProducerFactory] = None,
        options: Optional[RocksDBOptionsType] = None,
        stop_event: Optional[Event] = None,
        open_deadline: Optional[OpenDeadline] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/store.py#L19)

**Arguments**:

- `name`: a unique store name
- `stream_id`: a topic name for this store
- `base_dir`: path to a directory with the state
- `changelog_producer_factory`: a ChangelogProducerFactory instance
if using changelogs
- `options`: RocksDB options. If `None`, the default options will be used.
- `stop_event`: an application stop signal shared with the store
partitions so their open-retry loop can abort promptly on shutdown.
- `open_deadline`: a shared per-assign open-time budget shared with
the store partitions so their open-retry loop can honour the total
RocksDB-open budget for a single rebalance assignment.

<a id="quixstreams.state.rocksdb.windowed.partition"></a>

## quixstreams.state.rocksdb.windowed.partition

<a id="quixstreams.state.rocksdb.windowed.partition.WindowedRocksDBStorePartition"></a>

### WindowedRocksDBStorePartition

```python
class WindowedRocksDBStorePartition(RocksDBStorePartition)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/partition.py#L10)

A base class to access windowed state in RocksDB.
It represents a single RocksDB database.

Besides the data, it keeps track of the latest observed timestamp and
stores the expiration index to delete expired windows.

Windowed stores have their own retention model (``grace_ms``) and opt
out of the always-on per-write TTL stamp; values in their column
families are stored verbatim, no expiry prefix.

<a id="quixstreams.state.rocksdb.windowed.partition.WindowedRocksDBStorePartition.iter_keys"></a>

#### WindowedRocksDBStorePartition.iter\_keys

```python
def iter_keys(cf_name: str = "default") -> Iterator[bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/partition.py#L25)

Iterate over all keys in the DB.

Addition and deletion of keys during iteration is not supported.

**Arguments**:

- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

An iterable of keys

<a id="quixstreams.state.rocksdb.windowed.partition.WindowedRocksDBStorePartition.begin"></a>

#### WindowedRocksDBStorePartition.begin

```python
def begin() -> WindowedRocksDBPartitionTransaction
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/partition.py#L37)

Start a new `WindowedRocksDBPartitionTransaction`

Using `WindowedRocksDBPartitionTransaction` is a recommended way for accessing the data.

<a id="quixstreams.state.rocksdb.windowed.metadata"></a>

## quixstreams.state.rocksdb.windowed.metadata

<a id="quixstreams.state.rocksdb.windowed.transaction"></a>

## quixstreams.state.rocksdb.windowed.transaction

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction"></a>

### WindowedRocksDBPartitionTransaction

```python
class WindowedRocksDBPartitionTransaction(RocksDBPartitionTransaction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L56)

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.key_from_prefix"></a>

#### WindowedRocksDBPartitionTransaction.key\_from\_prefix

```python
def key_from_prefix(prefix: bytes, message_key: Any) -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L103)

Reverse `as_state()`: map a store prefix back to the message key.

**Arguments**:

- `prefix`: a store prefix, e.g. as yielded by `expire_all_windows()`
- `message_key`: the key of the record being processed. Only its type
is read: `as_state()` stores `bytes` keys verbatim and serializes
every other key.

**Returns**:

the message key the prefix was built from

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.get_partition_timestamp"></a>

#### WindowedRocksDBPartitionTransaction.get\_partition\_timestamp

```python
def get_partition_timestamp() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L143)

Get the maximum event timestamp observed across the whole partition.

Stored in the "latest timestamps" cache under the empty prefix, which a
message key serializing to empty bytes also shares. Returns 0 when nothing
has been observed yet.

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.advance_partition_timestamp"></a>

#### WindowedRocksDBPartitionTransaction.advance\_partition\_timestamp

```python
def advance_partition_timestamp(timestamp_ms: int) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L153)

Monotonically raise the partition-wide watermark and return its new value.

**Arguments**:

- `timestamp_ms`: the event timestamp of the message being processed.

**Returns**:

the watermark after the update, i.e.
`max(timestamp_ms, previous watermark)`.

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.get_expiry_checkpoint"></a>

#### WindowedRocksDBPartitionTransaction.get\_expiry\_checkpoint

```python
def get_expiry_checkpoint(prefix: bytes = b"") -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L172)

Get the expiry cursor stored for `prefix`, or `None` when unset.

Two distinct meanings share this cache, keyed by prefix:
- for a message-key prefix it is the **start** of the last expired window,
  exactly like the cursor `expire_windows` maintains;
- for the empty prefix it is the partition-wide expiry checkpoint used by
  session windows: the earliest watermark value at which some session in
  the partition may close. A message key serializing to empty bytes shares
  that slot.

**Arguments**:

- `prefix`: The key prefix. Default - the partition-wide slot.

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.set_expiry_checkpoint"></a>

#### WindowedRocksDBPartitionTransaction.set\_expiry\_checkpoint

```python
def set_expiry_checkpoint(timestamp_ms: int, prefix: bytes = b"") -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L188)

Persist the expiry cursor for `prefix`. See `get_expiry_checkpoint`.

**Arguments**:

- `timestamp_ms`: The cursor value to store.
- `prefix`: The key prefix. Default - the partition-wide slot.

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.iter_windows"></a>

#### WindowedRocksDBPartitionTransaction.iter\_windows

```python
def iter_windows(prefix: bytes,
                 start_from_ms: int = 0,
                 start_to_ms: Optional[int] = None,
                 backwards: bool = False) -> Iterator[WindowDetail]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L201)

Lazily iterate over the windows of `prefix` ordered by window start.

Unlike `get_windows()`, this method:
- has an **inclusive** lower bound, so a window starting at 0 is returned
  for `start_from_ms=0`;
- accepts `start_to_ms=None` for an unbounded upper bound;
- is a generator that reaches its first element in `O(log n)` instead of
  materialising the whole range into a list.

RocksDB orders window keys by `(prefix, start, end)`, so for one prefix the
iteration order is window-start order.

The uncommitted updates of this transaction are merged in, and callers may
delete windows while consuming the iterator.

**Arguments**:

- `prefix`: The key prefix used to identify and filter relevant windows.
- `start_from_ms`: The minimal window start time, inclusive.
- `start_to_ms`: The maximum window start time, inclusive.
`None` means unbounded.
- `backwards`: If True, yields windows from the greatest start down.

**Returns**:

An iterator of `((start, end), value, prefix)` tuples.

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.iter_prefixes"></a>

#### WindowedRocksDBPartitionTransaction.iter\_prefixes

```python
def iter_prefixes(cf_name: str = "default") -> Iterator[bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L275)

Yield each distinct message-key prefix present in the store, in key order.

Window keys are streamed once and deduplicated into prefixes, without
deserializing any value. Prefixes that exist only in this transaction's
uncommitted update cache are included.

**Arguments**:

- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

An iterator of prefixes.

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.expire_windows"></a>

#### WindowedRocksDBPartitionTransaction.expire\_windows

```python
def expire_windows(
        max_start_time: int,
        prefix: bytes,
        delete: bool = True,
        collect: bool = False,
        end_inclusive: bool = False) -> Iterable[ExpiredWindowDetail]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L427)

Get all expired windows with a set prefix from RocksDB up to the specified `max_start_time` timestamp.

This method marks the latest found window as expired in the expiration index,
so consecutive calls may yield different results for the same "latest timestamp".

How it works:
- First, it checks the expiration cache for the start time of the last expired
  window for the current prefix. If found, this value helps reduce the search
  space and prevents returning previously expired windows.
- Next, it iterates over window segments and identifies the windows that should
  be marked as expired.
- Finally, it updates the expiration cache with the start time of the latest
  windows found.

Collection behavior (when collect=True):
- For tumbling and hopping windows (created using .collect()), the window
  value is None and is replaced with the list of collected values.
- For sliding windows, the window value is [max_timestamp, None] where
  None is replaced with the list of collected values.
- Values are collected from a separate column family and obsolete values
  are deleted if delete=True.

**Arguments**:

- `max_start_time`: The timestamp up to which windows are considered expired, inclusive.
- `prefix`: The key prefix for filtering windows.
- `delete`: If True, expired windows will be deleted.
- `collect`: If True, values will be collected into windows.
- `end_inclusive`: If True, the end of the window will be inclusive.
Relevant only together with `collect=True`.

**Returns**:

A sorted list of tuples in the format `((start, end), value)`.

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.expire_all_windows"></a>

#### WindowedRocksDBPartitionTransaction.expire\_all\_windows

```python
def expire_all_windows(max_end_time: int,
                       step_ms: int,
                       delete: bool = True,
                       collect: bool = False,
                       offset_ms: int = 0) -> Iterable[ExpiredWindowDetail]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L520)

Get all expired windows for all prefix from RocksDB up to the specified `max_end_time` timestamp.

**Arguments**:

- `max_end_time`: The timestamp up to which windows are considered expired, inclusive.
- `delete`: If True, expired windows will be deleted.
- `collect`: If True, values will be collected into windows.
- `offset_ms`: Window ends are `offset_ms` past a multiple of `step_ms`.
Non-zero for hopping windows whose duration is not a multiple of the step.
If the stored "last expired" value is not such an end (it was written
without the offset), all stored windows are checked, so the ones
skipped before are expired too.

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.delete_windows"></a>

#### WindowedRocksDBPartitionTransaction.delete\_windows

```python
def delete_windows(max_start_time: int, delete_values: bool,
                   prefix: bytes) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L602)

Delete windows from RocksDB up to the specified `max_start_time` timestamp.

This method removes all window entries that have a start time less than or equal to the given
`max_start_time`. It ensures that expired data is cleaned up efficiently without affecting
unexpired windows.

How it works:
- It retrieves the start time of the last deleted window for the given prefix from the
deletion index. This minimizes redundant scans over already deleted windows.
- It iterates over the windows starting from the last deleted timestamp up to the `max_start_time`.
- Each window within this range is deleted from the database.
- After deletion, it updates the deletion index with the start time of the latest window
that was deleted to keep track of progress.
- Values with timestamps less than max_start_time are considered obsolete and are
deleted if delete_values=True, as they can no longer belong to any active window.

**Arguments**:

- `max_start_time`: The timestamp up to which windows should be deleted, inclusive.
- `delete_values`: If True, obsolete values will be deleted.
- `prefix`: The key prefix used to identify and filter relevant windows.

<a id="quixstreams.state.rocksdb.windowed.transaction.WindowedRocksDBPartitionTransaction.get_windows"></a>

#### WindowedRocksDBPartitionTransaction.get\_windows

```python
def get_windows(start_from_ms: int,
                start_to_ms: int,
                prefix: bytes,
                backwards: bool = False) -> list[WindowDetail]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/transaction.py#L657)

Get all windows within the specified time range.

This method retrieves all window entries that have a start time between
`start_from_ms` (exclusive) and `start_to_ms` (inclusive). The windows can be
retrieved in either forward or reverse chronological order.

How it works:
- It uses `_get_items` to fetch the raw key-value pairs within
  the specified time range.
- For each window, it parses the key to extract start and end timestamps.
- Values are deserialized before being returned.
- Results are returned as tuples of ((start_time, end_time), value).

**Arguments**:

- `start_from_ms`: The lower bound timestamp (exclusive) for window start times.
- `start_to_ms`: The upper bound timestamp (inclusive) for window start times.
- `prefix`: The key prefix used to identify and filter relevant windows.
- `backwards`: If True, returns windows in reverse chronological order.

**Returns**:

A list of tuples in the format ((start_ms, end_ms), value).

<a id="quixstreams.state.rocksdb.windowed"></a>

## quixstreams.state.rocksdb.windowed

<a id="quixstreams.state.rocksdb.windowed.serialization"></a>

## quixstreams.state.rocksdb.windowed.serialization

<a id="quixstreams.state.rocksdb.windowed.serialization.parse_window_key"></a>

#### parse\_window\_key

```python
def parse_window_key(key: bytes) -> tuple[bytes, int, int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/serialization.py#L13)

Parse the window key from Rocksdb into (message_key, start, end) structure.

Expected window key format:
<message_key>|<start>|<end>

**Arguments**:

- `key`: a key from Rocksdb

**Returns**:

a tuple with message key, start timestamp, end timestamp

<a id="quixstreams.state.rocksdb.windowed.state"></a>

## quixstreams.state.rocksdb.windowed.state

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState"></a>

### WindowedTransactionState

```python
class WindowedTransactionState(TransactionState, WindowedState)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L10)

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.__init__"></a>

#### WindowedTransactionState.\_\_init\_\_

```python
def __init__(transaction: "WindowedRocksDBPartitionTransaction",
             prefix: bytes)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L13)

A windowed state to be provided into `StreamingDataFrame` window functions.

**Arguments**:

- `transaction`: instance of `WindowedRocksDBPartitionTransaction`

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.get_window"></a>

#### WindowedTransactionState.get\_window

```python
def get_window(start_ms: int,
               end_ms: int,
               default: Any = None) -> Optional[Any]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L24)

Get the value of the window defined by `start` and `end` timestamps

if the window is present in the state, else default

**Arguments**:

- `start_ms`: start of the window in milliseconds
- `end_ms`: end of the window in milliseconds
- `default`: default value to return if the key is not found

**Returns**:

value or None if the key is not found and `default` is not provided

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.update_window"></a>

#### WindowedTransactionState.update\_window

```python
def update_window(start_ms: int, end_ms: int, value: Any,
                  timestamp_ms: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L40)

Set a value for the window.

This method will also update the latest observed timestamp in state partition
using the provided `timestamp_ms`.

**Arguments**:

- `start_ms`: start of the window in milliseconds
- `end_ms`: end of the window in milliseconds
- `value`: value of the window
- `timestamp_ms`: current message timestamp in milliseconds

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.add_to_collection"></a>

#### WindowedTransactionState.add\_to\_collection

```python
def add_to_collection(value: Any, id: Optional[int]) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L66)

Collect a value for collection-type window aggregations.

This method is used internally by collection windows (created using
.collect()) to store individual values. These values are later combined
during window expiration.

**Arguments**:

- `value`: value to be collected
- `timestamp_ms`: current message timestamp in milliseconds

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.get_from_collection"></a>

#### WindowedTransactionState.get\_from\_collection

```python
def get_from_collection(start: int, end: int) -> list[Any]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L83)

Return all values from a collection-type window aggregation.

**Arguments**:

- `start`: starting id of values to fetch (inclusive)
- `end`: end id of values to fetch (exclusive)

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.delete_from_collection"></a>

#### WindowedTransactionState.delete\_from\_collection

```python
def delete_from_collection(end: int, *, start: Optional[int] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L94)

Delete collected values with id less than end.

This method maintains a deletion index to track progress and avoid
re-scanning previously deleted values. It:
1. Retrieves the last deleted id from the cache
2. Scans values from last deleted id up to end
3. Updates the deletion index with the latest deleted id

**Arguments**:

- `end`: Delete values with id less than this value

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.get_latest_timestamp"></a>

#### WindowedTransactionState.get\_latest\_timestamp

```python
def get_latest_timestamp() -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L110)

Get the latest observed timestamp for the current message key.

Use this timestamp to determine if the arriving event is late and should be
discarded from the processing.

**Returns**:

latest observed event timestamp in milliseconds

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.expire_windows"></a>

#### WindowedTransactionState.expire\_windows

```python
def expire_windows(
        max_start_time: int,
        delete: bool = True,
        collect: bool = False,
        end_inclusive: bool = False) -> Iterable[ExpiredWindowDetail]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L122)

Get all expired windows from RocksDB up to the specified `max_start_time` timestamp.

This method marks the latest found window as expired in the expiration index,
so consecutive calls may yield different results for the same "latest timestamp".

**Arguments**:

- `max_start_time`: The timestamp up to which windows are considered expired, inclusive.
- `delete`: If True, expired windows will be deleted.
- `collect`: If True, values will be collected into windows.
- `end_inclusive`: If True, the end of the window will be inclusive.
Relevant only together with `collect=True`.

**Returns**:

A sorted list of tuples in the format `((start, end), value)`.

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.get_windows"></a>

#### WindowedTransactionState.get\_windows

```python
def get_windows(start_from_ms: int,
                start_to_ms: int,
                backwards: bool = False) -> list[WindowDetail]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L150)

Get all windows that start between "start_from_ms" and "start_to_ms".

**Arguments**:

- `start_from_ms`: The minimal window start time, exclusive.
- `start_to_ms`: The maximum window start time, inclusive.
- `backwards`: If True, yields windows in reverse order.

**Returns**:

A sorted list of tuples in the format `((start, end), value)`.

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.iter_windows"></a>

#### WindowedTransactionState.iter\_windows

```python
def iter_windows(start_from_ms: int = 0,
                 start_to_ms: Optional[int] = None,
                 backwards: bool = False) -> Iterator[WindowDetail]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L168)

Lazily iterate over the windows of the current message key, ordered by

window start.

Unlike `get_windows()`, the lower bound is **inclusive** (so a window
starting at 0 is returned for `start_from_ms=0`), the upper bound is
optional, and the result is a generator rather than a materialised list.

**Arguments**:

- `start_from_ms`: The minimal window start time, inclusive.
- `start_to_ms`: The maximum window start time, inclusive.
`None` means unbounded.
- `backwards`: If True, yields windows from the greatest start down.

**Returns**:

An iterator of tuples in the format `((start, end), value, prefix)`.

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.get_expiry_checkpoint"></a>

#### WindowedTransactionState.get\_expiry\_checkpoint

```python
def get_expiry_checkpoint() -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L195)

Get the start timestamp of the last expired window for the current message
key, or `None` if no window has expired yet.

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.set_expiry_checkpoint"></a>

#### WindowedTransactionState.set\_expiry\_checkpoint

```python
def set_expiry_checkpoint(timestamp_ms: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L202)

Store the start timestamp of the last expired window for the current

message key.

**Arguments**:

- `timestamp_ms`: the start timestamp of the last expired window.

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.delete_windows"></a>

#### WindowedTransactionState.delete\_windows

```python
def delete_windows(max_start_time: int, delete_values: bool) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L213)

Delete windows from RocksDB up to the specified `max_start_time` timestamp.

This method removes all window entries that have a start time less than or equal
to the given `max_start_time`. It ensures that expired data is cleaned up
efficiently without affecting unexpired windows.

**Arguments**:

- `max_start_time`: The timestamp up to which windows should be deleted, inclusive.
- `delete_values`: If True, values with timestamps less than max_start_time
will be deleted, as they can no longer belong to any active window.

<a id="quixstreams.state.rocksdb.windowed.state.WindowedTransactionState.delete_window"></a>

#### WindowedTransactionState.delete\_window

```python
def delete_window(start_ms: int, end_ms: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/windowed/state.py#L231)

Delete a specific window from the state store.

This method removes a single window entry with the specified start and end timestamps.

**Arguments**:

- `start_ms`: The start timestamp of the window to delete
- `end_ms`: The end timestamp of the window to delete

<a id="quixstreams.state.rocksdb.options"></a>

## quixstreams.state.rocksdb.options

<a id="quixstreams.state.rocksdb.options.RocksDBOptions"></a>

### RocksDBOptions

```python
@dataclasses.dataclass(frozen=True)
class RocksDBOptions(RocksDBOptionsType)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/options.py#L60)

RocksDB database options.

**Arguments**:

- `dumps`: function to dump data to JSON
- `loads`: function to load data from JSON
- `open_max_retries`: number of times to retry opening the database
if it's locked by another process. To disable retrying, pass 0
- `open_retry_backoff`: number of seconds to wait between each retry.
- `on_corrupted_recreate`: when True, the corrupted DB will be destroyed
if the `use_changelog_topics=True` is also set on the Application.
If this option is True, but `use_changelog_topics=False`,
the DB won't be destroyed.
Note: risk of data loss! Make sure that the changelog topics are up-to-date before disabling it in production.
Default - `True`.
- `block_cache_size`: size of the RocksDB block cache, in bytes.
This is an **aggregate ceiling for the whole process**: one cache of this
size is shared by every store partition, following RocksDB's own guidance
that a single block cache be shared across databases. It is not a
per-partition budget, so a 32-partition application does not reserve 32
times this value.
A cache is filled lazily, so a small deployment never realizes the full
capacity; size it against total available memory rather than per store.
Note that index and bloom-filter blocks are held outside this budget
(``cache_index_and_filter_blocks`` is not enabled), so real usage is this
value plus roughly ``bloom_filter_bits_per_key / 8`` bytes per key.
Default - ``1 GiB``.
- `max_evictions_per_flush`: cap on TTL-driven evictions performed
during a single ``flush()`` for stores with TTL enabled. Larger values
increase per-flush latency but let the sweep keep up with higher
steady-state expiration rates. Only meaningful for TTL-enabled
stores; ignored otherwise.

This is the sweep's throughput dial, and it is the one to reach for:
the drain rate is ``max_evictions_per_flush / commit_interval``, but a
checkpoint's cost is mostly *fixed* (a producer flush barrier plus an
offset commit, milliseconds against a remote broker), so shrinking
``commit_interval`` buys no drain speed and starves message processing.
Raise this instead.

**Interaction with the producer queue.** Each eviction produces one
changelog tombstone (see ``ttl_changelog_tombstones``), so a sweep can
enqueue far more records than librdkafka's
``queue.buffering.max.messages`` (default ``100_000``) would appear to
allow. In practice it does not, because ``Producer.produce()`` polls
after every produce, so against a live broker the queue is a rolling
window rather than an accumulator: enqueueing ``150_000`` tombstones was
measured to peak at a queue depth of **~6,800 (6.8% of the default)**,
with the checkpoint's producer flush completing in ~4ms. The drain rate
governs, not the queue depth.

Two situations still bound it: the peak depth scales with
partitions-per-process (roughly ~15 partitions sweeping concurrently at
that depth would approach the default cap, so raise
``queue.buffering.max.messages`` for high partition counts), and a broker
that is not draining at all will raise ``BufferError`` once the queue
genuinely fills — though by then the application has larger problems.
``queue.buffering.max.kbytes`` (~1 GB default) is a second cap that binds
first for multi-KB records.
Default - ``150_000``. Measured on one partition against a live broker: a
full ``150_000``-eviction sweep completed in **1.12s** (index scan 0.31s,
produces 0.53s, flush 0.004s, commit 0.27s) — a ~268x margin under a 300s
``max.poll.interval.ms``. The original ``10_000`` sustained only ~300
evictions/s once checkpoints grew, which loses the race against expiry
and lets the store grow without bound.
- `max_sweep_duration`: time limit in seconds for the TTL sweep of one
store partition during a single ``flush()``. It works next to
``max_evictions_per_flush``: the sweep stops when either limit is
reached, and the next flush continues from there. The sweep always
handles at least one entry of the expiry index, so expiry cannot stall.

``max_evictions_per_flush`` bounds the sweep by count, and each entry
costs one read from disk. On slow or throughput-limited storage (for
example a network filesystem) the time for that count has no upper
bound, and the sweep runs inside the checkpoint commit: a slow sweep
can exceed ``transaction.timeout.ms`` or ``max.poll.interval.ms``.
Set this option to give the sweep of each store partition a fixed
time limit. The limit applies per store partition, so the total per
checkpoint is up to this value times the number of assigned store
partitions. On a revoke the Application ignores it and gives the
sweeps no time, so the store is released quickly.

When it is ``None``, the Application limits the sweeps automatically:
all store partitions of one checkpoint share a time budget of 25% of
``transaction.timeout.ms`` (with ``processing_guarantee="exactly-once"``)
or 25% of ``max.poll.interval.ms`` (otherwise). Each store partition
with expiry work gets an equal share of the time that is left, so one slow partition
cannot use the time of the others.
Must be strictly positive if set; ``<= 0`` or NaN raises ``ValueError``
at construction. Only meaningful for TTL-enabled stores.
Default - ``None`` (the automatic budget of the checkpoint).
- `max_background_jobs`: maximum number of concurrent RocksDB background
jobs (flushes and compactions) per store partition.
Must be strictly positive if set.
Default - ``None`` (the RocksDB default, ``2``).
- `rocksdict_options_callback`: a function that receives the
``rocksdict.Options`` object after all the settings above are applied,
and can adjust it in place. Use it for RocksDB settings that this class
does not expose, for example
``lambda opts: opts.set_level_zero_file_num_compaction_trigger(8)``
or a rate limiter (``opts.set_ratelimiter(...)``).
Settings changed here are not validated by Quix Streams.
Default - ``None``.
- `legacy_records_ttl`: expiry for pre-existing records when enabling
TTL on a **populated** legacy store that already holds un-stamped
records. When ``None`` (the default), the migration still completes:
the pre-existing records are backfilled using the ttl the service
itself uses (the max ``ttl=`` in the triggering flush) and a WARNING
names the implicit value. When set to a strictly positive
``timedelta``, that value is used instead: the partition **backfills**
its pre-existing un-stamped records with a uniform expiry of
``high_water + legacy_records_ttl`` (event-time high-water at the
enable moment) and flips into TTL mode in place — no state deletion.
New records keep getting their true event-time expiry. The backfill
runs exactly once; a redeploy / restart never re-runs it. Ignored for
windowed / timestamped stores (they opt out of the TTL stamp
machinery at the class level). Must be strictly positive if set;
``<= 0`` raises ``ValueError`` at construction.
Default - ``None``.
- `legacy_backfill_chunk_size`: number of pre-existing records re-stamped
per write-batch during the one-time legacy backfill (see
``legacy_records_ttl``). The backfill iterates the populated default CF
in chunks of this size; each chunk is re-stamped, produced to the
changelog, flushed, and committed before the next chunk is read, so peak
transient memory is bounded to one chunk regardless of total store size.
Lower it on memory-constrained deployments. Only meaningful on the single
backfilling flush; ignored otherwise and on windowed / timestamped
stores. Must be strictly positive; ``<= 0`` raises ``ValueError`` at
construction.
Default - ``150_000``. Raising it mainly reduces the number of confirming
flushes (one broker round-trip each), whose fixed cost otherwise dominates
a large backfill; the producer-queue note under
``max_evictions_per_flush`` applies here too.
- `ttl_changelog_tombstones`: when ``True`` (the default), TTL-driven
evictions are also produced to the changelog as tombstones
(``value=None``) so log compaction physically reclaims expired keys in
step with the local store — ``cleanup.policy=compact`` alone then shrinks
the changelog as keys expire (no ``delete`` policy / retention tuning
needed to reclaim). When ``False``, evictions are local-only (the
pre-change behavior): the changelog keeps each expired key's last record
until compacted by other means, and rebuilds rely on the read-time
expiry filter. Read-time consistency is identical either way. Only
meaningful for TTL-enabled stores; ignored for windowed / timestamped
stores and for no-``ttl=`` workloads.
Default - ``True``.
- `ttl_rollback`: operational lever that UNDOES an automatic adoption of
a v3.24.0-stamped store, putting it back in legacy mode.

When a store opened by an older release wrote TTL-stamped values without
recording that it had TTL enabled, this release recognises the stamps
and adopts the store into TTL mode automatically. The adoption is
reversible until a live ``state.set(..., ttl=...)`` write confirms it.
Turn this lever on and restart if that adoption was wrong for your
store: values that were already adopted on this volume are restored
byte-identical from their backup, and a store rebuilt from its changelog
is left in legacy mode instead of being adopted. A store whose TTL mode
was established by this release's own migration, or one whose adoption
has already been confirmed, is unaffected.

Set it either here or as the environment variable
``QUIXSTREAMS_STATE_TTL_ROLLBACK=1``; the lever is on when either is
set, and the partition logs at open which of the two turned it on.
Prefer this option in Quix Cloud, where a deployment environment
variable that is not declared in the app's ``app.yaml`` is silently
dropped on redeploy — a lever that can vanish between runs is not a
lever you can reason about afterwards. Intended as a temporary measure:
clear it once the store is in the mode you want.
Mutually exclusive with ``ttl_force_flip`` (setting both raises).
Default - ``False`` (off).
- `ttl_force_flip`: operational REPAIR lever, the inverse of
``ttl_rollback``: it forces a store into TTL mode and records the flip,
    then lets recovery finish any leftover migration.

    Use it when a store holds TTL-stamped values but has lost the on-disk
    evidence the automatic open-time repair needs to recognise them — for
    example after the state directory was rebuilt, or after a rollback that
    removed the TTL flag while leaving the values themselves stamped. The
    symptom is a crash loop in which every read of a stamped value fails in
    the value deserializer, and the raised ``StateMigrationError`` names
    this lever. Read the error before setting it: it is a manual assertion
    that the values in the store REALLY are TTL stamps, and on a genuinely
    legacy store it would make every read strip eight bytes of real data.

    Set it either here or as the environment variable
    ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP=1``, with the same precedence and
    open-time logging as ``ttl_rollback``. It is a no-op on a store that is
    already in TTL mode, so it is safe to leave set for one restart and then
    clear — which is how it is meant to be used.
    Mutually exclusive with ``ttl_rollback`` (setting both raises).
    Default - ``False`` (off).

Please see `rocksdict.Options` for a complete description of other options.

<a id="quixstreams.state.rocksdb.options.RocksDBOptions.to_options"></a>

#### RocksDBOptions.to\_options

```python
def to_options() -> rocksdict.Options
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/options.py#L352)

Convert parameters to `rocksdict.Options`

**Returns**:

instance of `rocksdict.Options`

<a id="quixstreams.state.rocksdb.store"></a>

## quixstreams.state.rocksdb.store

<a id="quixstreams.state.rocksdb.store.RocksDBStore"></a>

### RocksDBStore

```python
class RocksDBStore(Store)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/store.py#L18)

RocksDB-based state store.

It keeps track of individual store partitions and provides access to the
partitions' transactions.

<a id="quixstreams.state.rocksdb.store.RocksDBStore.__init__"></a>

#### RocksDBStore.\_\_init\_\_

```python
def __init__(
        name: str,
        stream_id: Optional[str],
        base_dir: str,
        changelog_producer_factory: Optional[ChangelogProducerFactory] = None,
        options: Optional[RocksDBOptionsType] = None,
        stop_event: Optional[Event] = None,
        open_deadline: Optional[OpenDeadline] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/store.py#L26)

**Arguments**:

- `name`: a unique store name
- `stream_id`: a topic name for this store
- `base_dir`: path to a directory with the state
- `changelog_producer_factory`: a ChangelogProducerFactory instance
if using changelogs
- `options`: RocksDB options. If `None`, the default options will be used.
- `stop_event`: an application stop signal shared with the store
partitions so their open-retry loop can abort promptly on shutdown.
- `open_deadline`: a shared per-assign open-time budget shared with
the store partitions so their open-retry loop can honour the total
RocksDB-open budget for a single rebalance assignment.

<a id="quixstreams.state.rocksdb.ttl_codec"></a>

## quixstreams.state.rocksdb.ttl\_codec

Codecs for the per-write TTL feature.

Two concerns live here:

1. The *value codec* — every value stored in a TTL-aware main column family is
   prefixed with an 8-byte big-endian uint64 millisecond expiry timestamp.
   Layout: ``expires_at_u64_be (8 bytes) || value_bytes``. The sentinel value
   ``SENTINEL_NEVER`` (``0xFFFFFFFFFFFFFFFF``) encodes "never expires"; entries
   carrying the sentinel always read back, never enter the secondary expiry
   index, and are never seen as expired by the read-time filter.

2. The *index codec* — every entry in the local-only ``__ttl_index__`` column
   family is keyed by ``expires_at_u64_be (8 bytes) || user_key_bytes`` and has
   an empty value. RocksDB's default byte-wise comparator yields expiry order,
   so a forward iterator on the index walks "oldest first". Index entries are
   only written for values whose stamp is *not* the sentinel.

See ``dev-planning/state-ttl/architecture.md`` for the design.

<a id="quixstreams.state.rocksdb.ttl_codec.is_sentinel"></a>

#### is\_sentinel

```python
def is_sentinel(stamp: int) -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/ttl_codec.py#L67)

Return ``True`` if ``stamp`` is the never-expires sentinel.

<a id="quixstreams.state.rocksdb.ttl_codec.clamp_additive_expiry"></a>

#### clamp\_additive\_expiry

```python
def clamp_additive_expiry(expiry_ms: int) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/ttl_codec.py#L72)

Clamp an *additive* legacy-backfill / recovery-completion expiry
(``enable_time + ttl``) to :data:`SENTINEL_NEVER` when it would land
``>= _MAX_PLAUSIBLE_STAMP_MS`` and therefore be refused by the read-side
strict validator (``_safe_decode_stamp``) on every subsequent read.

The per-write ``_compute_stamp`` path *rejects* an implausible stamp — there
it is a caller error. The backfill / completion paths instead derive the
expiry additively from an operator-supplied ``legacy_records_ttl`` (or the
batch-implicit ttl) plus the enable-time high-water, so an individually
plausible ttl can still sum past the readable bound. Rejecting there would
strand the entire migration (and every legacy record with it); instead the
record is kept never-expiring — still readable, and never mass-deleted,
honoring the no-state-reset guarantee. Callers emit a WARN when the clamp
fires. Returns ``expiry_ms`` unchanged when it is already below the bound.

<a id="quixstreams.state.rocksdb.ttl_codec.encode_ttl_value"></a>

#### encode\_ttl\_value

```python
def encode_ttl_value(expires_at_ms: int, value: bytes) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/ttl_codec.py#L114)

Prefix a serialized main-CF value with its 8-byte big-endian expiry stamp.

**Arguments**:

- `expires_at_ms`: absolute event-time expiry in milliseconds, or
:data:`SENTINEL_NEVER` for entries that should never expire.
- `value`: already-serialized value bytes.

**Raises**:

- `ValueError`: if ``expires_at_ms`` is outside ``[0, 2**64-1]``.

**Returns**:

stamped blob suitable for writing to the main CF.

<a id="quixstreams.state.rocksdb.ttl_codec.decode_ttl_value"></a>

#### decode\_ttl\_value

```python
def decode_ttl_value(blob: bytes) -> tuple[int, bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/ttl_codec.py#L128)

Strip the 8-byte big-endian expiry stamp from a TTL main-CF blob.

**Arguments**:

- `blob`: bytes previously produced by :func:`encode_ttl_value`.

**Raises**:

- `ValueError`: if the blob is shorter than the stamp prefix.

**Returns**:

``(expires_at_ms, value_bytes)``. ``expires_at_ms`` equals
:data:`SENTINEL_NEVER` for "never expires" entries.

<a id="quixstreams.state.rocksdb.ttl_codec.encode_index_key"></a>

#### encode\_index\_key

```python
def encode_index_key(expires_at_ms: int, user_key: bytes) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/ttl_codec.py#L147)

Build a sortable index-CF key: ``expires_at_be || user_key``.

Sorting on the encoded key gives ``(expires_at, user_key)`` order, which
means a forward iterator on the index column family naturally yields
the oldest expiries first.

**Arguments**:

- `expires_at_ms`: absolute event-time expiry, in milliseconds. Must
not be :data:`SENTINEL_NEVER` — sentinel-stamped entries skip the
index entirely.
- `user_key`: serialized user key (already prefix-encoded by the
transaction layer).

**Raises**:

- `ValueError`: if ``expires_at_ms`` is outside ``[0, 2**64-1]``.

**Returns**:

index-CF key bytes.

<a id="quixstreams.state.rocksdb.ttl_codec.decode_index_key"></a>

#### decode\_index\_key

```python
def decode_index_key(blob: bytes) -> tuple[int, bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/ttl_codec.py#L167)

Inverse of :func:`encode_index_key`.

**Arguments**:

- `blob`: bytes previously produced by :func:`encode_index_key`.

**Raises**:

- `ValueError`: if the blob is too short to contain the expiry stamp.

**Returns**:

``(expires_at_ms, user_key_bytes)``.

<a id="quixstreams.state.rocksdb.partition"></a>

## quixstreams.state.rocksdb.partition

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition"></a>

### RocksDBStorePartition

```python
class RocksDBStorePartition(StorePartition)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L313)

A base class to access state in RocksDB.

It represents a single RocksDB database.

Responsibilities:
 1. Managing access to the RocksDB instance
 2. Creating transactions to interact with data
 3. Flushing WriteBatches to the RocksDB
 4. Maintaining the per-write TTL machinery (8-byte expiry stamp on every
    value in the user-facing default CF, secondary expiry index in
    ``__ttl_index__``, partition high-water mark, bounded sweep on
    flush, recovery filter / index rebuild on changelog replay).

It opens the RocksDB on `__init__`. If the db is locked by another process,
it will retry according to `open_max_retries` and `open_retry_backoff` options.

**Arguments**:

- `path`: an absolute path to the RocksDB folder
- `options`: RocksDB options. If `None`, the default options will be used.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.high_water_ms"></a>

#### RocksDBStorePartition.high\_water\_ms

```python
@property
def high_water_ms() -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L1085)

Highest record event-time observed by any transaction on this
partition since the process started, or ``None`` for cold start.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.max_evictions_per_flush"></a>

#### RocksDBStorePartition.max\_evictions\_per\_flush

```python
@property
def max_evictions_per_flush() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L1093)

Cap on per-flush sweep evictions.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.legacy_records_ttl"></a>

#### RocksDBStorePartition.legacy\_records\_ttl

```python
@property
def legacy_records_ttl() -> Optional[timedelta]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L1098)

Opt-in TTL applied to pre-existing un-stamped records when TTL is
enabled on a populated legacy store. ``None`` = reject on populated
store (default); a positive ``timedelta`` = backfill in place.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.legacy_backfill_chunk_size"></a>

#### RocksDBStorePartition.legacy\_backfill\_chunk\_size

```python
@property
def legacy_backfill_chunk_size() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L1107)

Number of records re-stamped per write-batch during the backfill.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.ttl_changelog_tombstones"></a>

#### RocksDBStorePartition.ttl\_changelog\_tombstones

```python
@property
def ttl_changelog_tombstones() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L1112)

Whether TTL evictions are produced to the changelog as tombstones
(default ``True``) or kept local-only (``False`` — the pre-change sweep).
Consulted by the transaction layer at prepare-time to decide the sweep
path (see :meth:`sweep_expired_into_cache`).

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.advance_high_water"></a>

#### RocksDBStorePartition.advance\_high\_water

```python
def advance_high_water(timestamp: Optional[int]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L1121)

Advance the partition's high-water mark monotonically. Called by the
transaction layer on every TTL-aware ``set`` / ``get`` that carries a
timestamp. Late-arriving timestamps never roll the high-water back.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.complete_recovery"></a>

#### RocksDBStorePartition.complete\_recovery

```python
def complete_recovery() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L1467)

Recovery-finalize hook. Called once by the recovery manager
after this partition has replayed its changelog up to the high-watermark
and before it is handed to live processing.

Completes an **interrupted legacy-TTL migration**. During replay a MIXED
changelog (some ``__ttl_stamped__``-header records + some header-absent
legacy records) flips the partition into TTL mode on the first stamped
record (so ``_recovery_saw_stamped`` is True) and lands the leftover
legacy records verbatim while censusing their keys into
``__ttl_backfill_pending__``. Those leftovers are otherwise stranded as
never-expiring forever (the live ``ttl=`` write sees an already-flipped
partition and the backfill gate short-circuits).

Trigger:

- if there is no this-branch evidence at all (no header-true record
  replayed AND the store was not already flipped on disk at open) →
  BRANCH B, the cold classification. A census that is 100% TTL stamps
  under :func:`_stamp_evidence_for` and covers the whole default CF is
  provisionally ADOPTED (values verbatim, index rebuilt from their own
  stamps, backup + sweep guard) — including a census whose every stamp
  has already expired. A census holding bare 8-byte values, or one that
  covers only part of the default CF, is quarantined; anything less than
  100% stamped is genuine legacy and its orphan census is discarded, so
  the live first-``ttl=``-write backfill owns that store. Adoption must
  NOT be left to that backfill: it wraps whole values, and wrapping an
  already-stamped one double-stamps it.
- if the pending CF is empty AND no live backfill is durably marked in
  flight (``__ttl_backfill_in_progress__`` absent) → all-stamped /
  fully-migrated; nothing to complete beyond recording the done-marker.
  With that marker still armed the empty census proves nothing (a crash in
  the first backfill chunk's produce→commit window censuses nothing at
  all), so the done-marker is NOT latched — see the guard on that branch.
- else (stamped seen AND pending non-empty) → incomplete migration;
  **auto-finish** (revised from the removed reject):
  chunk-backfill exactly the pending keys, stamping each with a uniform
  ``expires_at_ms``, writing the ``__ttl_index__`` entry, producing a
  header-bearing stamped record to the changelog, and deleting the key
  from the pending CF as the chunk commits (the delete IS the durable
  progress cursor). The uniform expiry is:
    - ``legacy_records_ttl`` set → ``max(self._recovery_now_ms +
      _ttl_to_ms(legacy_records_ttl), survivor_evidence)``: the LATER of
      the two fully-formed EXPIRIES — the configured
      wallclock-at-rebuild window, and the surviving cohort's own latest
      expiry (``_recovery_max_survivor_expiry_ms``, else
      ``_max_index_stamp_ms()``). The cohort term is already an expiry,
      so it is compared, never used as a base to add the ttl to. This
      enforces cohort uniformity: the sweep and the read filter judge the
      leftovers on ``_high_water_ms`` — event time, which replay never
      advances — so a wallclock-only expiry lets an event-ahead store
      sweep them while their stamped cohort-mates live on;
    - ``legacy_records_ttl`` absent → the survivor-derived expiry
      ``self._recovery_max_survivor_expiry_ms`` (a future stamp shared
      with the leftovers' backfill cohort), or ``SENTINEL_NEVER`` +
      a WARN in the degenerate all-expired case (no surviving future
      stamp). This replaces the removed config-absent reject — a rebuilt
      node cannot know the original flip ttl (it lived in a LOCAL_ONLY_CF
      never on the changelog), so it derives a safe finite value from the
      replayed cohort instead of erroring.

Un-gated by the live flip flag (the partition is already flipped). Idempotent
and convergent across interrupts: an interrupted run leaves the still-pending
keys in the CF; the next cold restore rebuilds pending from the (now-more-
stamped) changelog and resumes over exactly the remainder.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.corroborate_adoption"></a>

#### RocksDBStorePartition.corroborate\_adoption

```python
def corroborate_adoption() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L2834)

Adoption corroboration: a live ``state.set(..., ttl=...)`` write
confirms a PROVISIONAL cold-heuristic adoption is genuine. Called from the
transaction's :meth:`prepare` after :meth:`_maybe_flip_or_reject` and BEFORE
``super().prepare()`` (the changelog-commit barrier). One-time per partition:

1. produce the durable migration-done marker (changelog-first,
   confirm-or-raise) so any FUTURE cold rebuild is deterministic via the
   done-marker index-rebuild path;
2. clear ``__ttl_adopt_pending__`` and set ``_adopt_provisional = False`` —
   the sweep re-enables and reclaims now-past adopted records (the
   corroborating flush's own sweep runs right after this hook).

**The backup drop is DEFERRED.** The irreversible
``__ttl_adopt_backup__`` drop is NOT done here; it runs from
:meth:`finalize_corroboration_teardown`, which the transaction calls ONLY
after ``super().prepare()`` succeeds. If ``super().prepare()`` fails (e.g. a
changelog producer error) the transaction is FAILED and the backup CF is
left intact, so a subsequent rollback is still possible. A crash that
interrupts the teardown is reconciled at the next open by
:meth:`_finish_interrupted_corroboration` (the durable done-marker proves
corroboration succeeded).

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.finalize_corroboration_teardown"></a>

#### RocksDBStorePartition.finalize\_corroboration\_teardown

```python
def finalize_corroboration_teardown() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L2873)

Deferred, post-commit-barrier teardown of a corroboration.

Drops the reversible ``__ttl_adopt_backup__`` CF. The transaction invokes
this ONLY after ``super().prepare()`` has succeeded, so an aborted prepare
never destroys the backup and rollback stays possible until corroboration
actually reaches the commit barrier. Idempotent: the open-time reconciliation
(:meth:`_finish_interrupted_corroboration`) repeats the drop if a crash
interrupts this step.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.has_incomplete_ttl_migration"></a>

#### RocksDBStorePartition.has\_incomplete\_ttl\_migration

```python
def has_incomplete_ttl_migration() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L3707)

Whether a durably-recorded legacy-TTL migration is flipped-but-unfinished
and must be completed by :meth:`complete_recovery`. Consulted by
``RecoveryPartition.needs_recovery_check`` so an
offset-caught-up restart (``highwater-1 == offset``) still runs the
completion pass instead of stranding the leftover legacy records.

True iff ALL of:

- the partition is flipped into TTL mode (``uses_ttl_stamps`` loaded True
  at open, or set True there by :meth:`_repair_unflagged_stamped_store` --
  the cheap gate that no-ops the 99% legacy path). The repair path matters:
  flipping an unflagged store at open is what makes this probe answer True
  and so forces the recovery pass that completes its migration with the
  data partitions paused;
- no durable "migration done" marker exists (else the migration is done);
- AND any completion track still has work:
  - the ``__ttl_backfill_in_progress__`` metadata marker is set: a live
    :meth:`backfill_legacy_records` armed it BEFORE its first chunk's
    produce and never cleared it. A crash inside that FIRST chunk's
    produce→commit window leaves BOTH CF-based tracks empty — the ledger
    only becomes non-empty once a chunk commits locally, and the
    never-produced leftovers never replay and so never enter the census —
    while the replayed chunk still flips the store store-wide. Without
    this marker that strand is invisible to every completion track; OR
  - the ``__ttl_backfill_pending__`` census holds ≥1 leftover key (the
    recovery-completion / MIXED-changelog track); OR
  - the ``__ttl_backfill_stamped__`` ledger holds ≥1 key: an
    interrupted *live* backfill that flipped via changelog replay but
    never wrote its done-marker. Its leftovers live below the replayed
    offset range (never censused), so the pending census can be empty
    while the migration is genuinely unfinished — the ledger's presence
    is what forces the offset-caught-up second restart to run the resume
    (:meth:`_resume_interrupted_live_backfill`).

Ordered cheapest-first with short-circuits: a legacy store returns on the
first check with no CF scans; the in-progress marker (a single metadata
point-get) is probed before either CF scan, then pending, then the ledger
(any one satisfies the OR).

Read-only end to end: every sub-probe treats an absent bookkeeping CF
(``__ttl_system__`` / ``__ttl_backfill_pending__`` /
``__ttl_backfill_stamped__``) as its empty/False answer without creating
it, so probing a store with no migration activity leaves it
byte-identical (CF existence is a classification signal elsewhere). The
marker probe reads ``__metadata__``, which every opened store already has
and whose existence is not a classification signal.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.write"></a>

#### RocksDBStorePartition.write

```python
def write(cache: PartitionTransactionCache,
          changelog_offset: Optional[int],
          batch: Optional[WriteBatch] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4149)

Write data to RocksDB.

For TTL-enabled partitions this also persists the high-water mark and
runs the bounded sweep over the secondary expiry index, all within
the same WriteBatch so the on-disk commit is atomic.

For legacy / unflipped partitions (the 99% no-TTL workload) the path
is byte-identical to v3.23.6: no stamp prefix, no high-water write,
no sweep, no index CF use. The hot-path branch is a single Python
attribute check.

**Arguments**:

- `cache`: The modified data
- `changelog_offset`: The changelog message offset of the data.
- `batch`: prefilled `rocksdict.WriteBatch`, optional.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.main_cf_has_user_data"></a>

#### RocksDBStorePartition.main\_cf\_has\_user\_data

```python
def main_cf_has_user_data() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4277)

Return True if the default column family already contains at least one
entry. Used by the transaction layer at flush time to decide between
the empty-store flip path and the populated-store auto-backfill path.

``seek_to_first`` on the default CF runs once per partition lifetime
(only on the flush that flips), so its cost is irrelevant.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.flip_into_ttl_mode"></a>

#### RocksDBStorePartition.flip\_into\_ttl\_mode

```python
def flip_into_ttl_mode(batch: WriteBatch) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4288)

Atomically flip this partition into TTL mode.

Called by the transaction layer from ``flush()`` when a TTL write is
detected on a partition whose default CF is empty (the empty-store
fast path). Writes ``__ttl_enabled__`` and ``__ttl_format_version__``
to the metadata CF in the **same** ``batch`` as the first stamped
user writes, so the change is atomic on disk and replayable through
the changelog.

After this call:

- ``self.uses_ttl_stamps`` is True; the next transaction starts in
  TTL mode and stamps inline.
- The ``__ttl_index__`` CF exists; subsequent writes can index
  non-sentinel entries.
- The ``__ttl_format_version__`` marker is on disk; future opens
  take the TTL-aware branch in ``__init__``.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.backfill_legacy_records"></a>

#### RocksDBStorePartition.backfill\_legacy\_records

```python
def backfill_legacy_records(expires_at_ms: int,
                            changelog_producer: Optional[ChangelogProducer],
                            processed_offsets: Optional[dict[str, int]],
                            staged_default_keys: set[bytes],
                            chunk_size: int,
                            skip_already_stamped: bool = True) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4319)

Provably-complete backfill: census the full default-CF key list FIRST,

then chunk over that
frozen list, point-getting each value fresh and re-stamping it with a
uniform ``expires_at_ms`` expiry.

**Peak memory.** Peak transient memory is
**O(census key count)** — the full sorted ``key_list`` is materialized up
front (~80 B/key), which is exactly what ``_CENSUS_SPILL_WARN_THRESHOLD``
guards. Only the *values* are chunk-bounded: each chunk point-gets and
holds one ``chunk_size`` batch of values at a time, persisting and
producing it before reading the next. (An earlier docstring incorrectly
claimed peak memory ≈ one chunk; the key list dominates.)

Called by the transaction layer from ``prepare()`` when a TTL write is
detected on a partition whose default CF is **populated** *and*
``legacy_records_ttl`` is set (the backfill branch of
``_maybe_flip_or_reject``). The companion empty-store flip path
(:meth:`flip_into_ttl_mode`) handles the empty-CF case.

**Why census-then-chunk (no iterate-while-write).** The earlier design
held a single live forward iterator over the default CF *while* writing
re-stamped values back into that same CF. At real scale (200k+ keys,
SST flushes/compactions triggered mid-iteration) that read-while-write
pattern can skip or duplicate keys — and a single skipped key flips a
populated store into TTL mode with an un-stamped value, which the read
path then mis-strips → corruption (the live incident). Instead we freeze
the set of keys to stamp up front via a single ``keys()`` scan and drive
the write loop from that frozen Python list, point-getting each value
with ``default_cf.get(key)``. The read driver is independent of the CF's
live structure, so every census key is visited **exactly once**.

**Stamped-key ledger resume (crash-safe against interleaved writes).**
This **supersedes** the original integer-cursor-over-a-re-sorted-list
resume, which double-wrapped/skipped keys when a legacy
write landed between a crash and the resume (the sorted census shifted
under a stale integer index). Instead, each chunk records the
keys it stamped in the local-only ``__ttl_backfill_stamped__`` ledger CF,
PUT in the **same WriteBatch** as the stamped values so ledger and data
commit atomically. The census then excludes both ``staged_default_keys``
and every ledger member. **Invariant:** on any (re-)run the census is
exactly ``{keys on disk} − {staged} − {already stamped}``, which is
insensitive to population changes across the crash gap — a fresh legacy
key written during the gap is simply a not-yet-stamped census key and
gets stamped; an already-stamped key is a ledger member and is excluded,
so it is never re-read and never re-wrapped (no double-wrap). No integer
index into a re-sorted list is ever consulted for resume.

**In-progress marker (first-chunk crash window).** The ledger above only
becomes non-empty once a chunk COMMITS LOCALLY, but this method is
changelog-first (produce + flush-confirm, THEN commit). A crash inside the
FIRST chunk's produce→commit window therefore leaves that chunk durable on
the changelog with an empty ledger, an empty pending census (the leftovers
were never produced, so they never replay and never get censused) and a
still-legacy store — and the next warm restart replays the chunk, flips
the store STORE-WIDE, and finds nothing to complete. To keep that window
detectable, the durable local-only ``__ttl_backfill_in_progress__`` marker
is armed in its OWN commit BEFORE the chunk loop and cleared after the
last chunk commits. While it is set,

**Arguments**:

- `expires_at_ms`: uniform absolute event-time expiry to stamp on
every pre-existing record (``high_water + legacy_records_ttl``).
- `changelog_producer`: the partition's changelog producer, or
``None`` when changelog topics are disabled (chunks still persist
locally; production is skipped).
- `processed_offsets`: accepted for call-signature compatibility but
deliberately NOT encoded into the changelog headers — migration
re-stamps are always-apply records (see the header build below), so
they carry no processed offsets, unlike the base ``_prepare`` path.
Retained because callers still pass their triggering offset.
- `staged_default_keys`: serialized default-CF keys present in the
current transaction's update cache (genuine in-batch user writes).
They are skipped here and re-stamped with their own true pending
stamp by ``_restamp_default_cf_cache_for_flip``.
- `skip_already_stamped`: leave values that are ALREADY TTL stamps
byte-identical (index + ledger only, no re-wrap, no produce) instead
of stamping them a second time. Default True; only the ledger-driven
resume passes False (see above).

**Returns**:

count of pre-existing records re-stamped on this run (already-
stamped values, ledger members, staged, and deleted-since-census keys
are not counted).

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.get"></a>

#### RocksDBStorePartition.get

```python
def get(key: bytes,
        cf_name: str = "default") -> Union[bytes, Literal[Marker.UNDEFINED]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4770)

Get a key from RocksDB.

**Arguments**:

- `key`: a key encoded to `bytes`
- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

a value if the key is present in the DB. Otherwise, `default`

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.iter_items"></a>

#### RocksDBStorePartition.iter\_items

```python
def iter_items(lower_bound: bytes,
               upper_bound: Optional[bytes] = None,
               backwards: bool = False,
               cf_name: str = "default") -> Iterator[tuple[bytes, bytes]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4787)

Iterate over key-value pairs within a specified range in a column family.

**Arguments**:

- `lower_bound`: The lower bound key (inclusive) for the iteration range.
- `upper_bound`: The upper bound key (exclusive) for the iteration range.
`None` means the range is unbounded above.
- `backwards`: If `True`, iterate in reverse order (descending).
Default is `False` (ascending).
- `cf_name`: The name of the column family to iterate over.
Default is "default".

**Raises**:

- `ValueError`: if `backwards=True` is combined with no upper bound,
leaving no key to seek from.

**Returns**:

An iterator yielding (key, value) tuples.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.exists"></a>

#### RocksDBStorePartition.exists

```python
def exists(key: bytes, cf_name: str = "default") -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4857)

Check if a key is present in the DB.

**Arguments**:

- `key`: a key encoded to `bytes`.
- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

`True` if the key is present, `False` otherwise.

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.get_changelog_offset"></a>

#### RocksDBStorePartition.get\_changelog\_offset

```python
def get_changelog_offset() -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4868)

Get offset that the changelog is up-to-date with.

**Returns**:

offset or `None` if there's no processed offset yet

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.write_changelog_offset"></a>

#### RocksDBStorePartition.write\_changelog\_offset

```python
def write_changelog_offset(offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4880)

Write a new changelog offset to the db.

To be used when we simply need to update the changelog offset without touching
the actual data.

**Arguments**:

- `offset`: new changelog offset

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.close"></a>

#### RocksDBStorePartition.close

```python
def close()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4893)

Close the underlying RocksDB

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.path"></a>

#### RocksDBStorePartition.path

```python
@property
def path() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4947)

Absolute path to RocksDB database folder

**Returns**:

file path

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.destroy"></a>

#### RocksDBStorePartition.destroy

```python
@classmethod
def destroy(cls, path: str)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4955)

Delete underlying RocksDB database

The database must be closed first.

**Arguments**:

- `path`: an absolute path to the RocksDB folder

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.get_column_family_handle"></a>

#### RocksDBStorePartition.get\_column\_family\_handle

```python
def get_column_family_handle(cf_name: str) -> ColumnFamily
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4965)

Get a column family handle to pass to it WriteBatch.

This method will cache the CF handle instance to avoid creating them
repeatedly.

**Arguments**:

- `cf_name`: column family name

**Returns**:

instance of `rocksdict.ColumnFamily`

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.get_or_create_column_family"></a>

#### RocksDBStorePartition.get\_or\_create\_column\_family

```python
def get_or_create_column_family(cf_name: str) -> Rdict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L4980)

Get a column family instance.

This method will cache the CF instance to avoid creating them repeatedly.

**Arguments**:

- `cf_name`: column family name

**Returns**:

instance of `rocksdict.Rdict` for the given column family

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.set_sweep_time_limit"></a>

#### RocksDBStorePartition.set\_sweep\_time\_limit

```python
def set_sweep_time_limit(seconds: Optional[float],
                         force: bool = False) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L5007)

Set the time limit in seconds for the next TTL sweep. It is the share
of the checkpoint's time budget for this partition. An explicit
``max_sweep_duration`` option takes priority over it, unless ``force``
is set (the checkpoint does that on a revoke).

<a id="quixstreams.state.rocksdb.partition.RocksDBStorePartition.sweep_expired_into_cache"></a>

#### RocksDBStorePartition.sweep\_expired\_into\_cache

```python
def sweep_expired_into_cache(cache: PartitionTransactionCache,
                             staged_default_keys: set[bytes],
                             staged_ttl_index_keys: set[bytes]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/partition.py#L5218)

Prepare-time sweep (the changelog-tombstone ON path).

Identical eviction logic to :meth:`_run_sweep`, but stages its deletes
into the transaction ``cache`` instead of a ``WriteBatch``, and takes the
``staged_*`` guard sets from the caller (derived from the same cache) so
the `1129` same-flush protections are preserved byte-for-byte:

- a main-CF eviction → ``cache.delete(user_key, cf_name="default")``,
  which the base ``_prepare`` turns into a changelog tombstone
  (``value=None`` + ``__ttl_stamped__`` header) AND ``write()`` applies as
  a local delete — the exact route a user ``state.delete()`` takes, so the
  changelog physically shrinks under compaction in step with the store;
- index-CF GC → ``cache.delete(index_key, cf_name=TTL_INDEX_CF_NAME)``,
  which is LOCAL-ONLY (``__ttl_index__`` ∈ ``LOCAL_ONLY_CFS``, so
  ``_prepare`` skips it) and applied only by ``write()``.

Runs in ``prepare()`` AFTER ``_maybe_flip_or_reject`` (so the runtime flip
+ freshly-stamped cache writes are visible) and BEFORE ``super().prepare()``
(so tombstones ride the same changelog batch as the user writes). It reads
committed disk state (``main_cf.get`` / disk index iterator) exactly as the
write-time sweep did — this tx has committed nothing yet — so the eviction
decisions are byte-identical; only the delete sink changes.

``prefix=b""`` is passed for every ``cache.delete``: the cache stores
deletes in a flat, prefix-independent set and only uses ``prefix`` to pop a
pending update — but the guards below guarantee a staged key is never
evicted, so that pop is always a no-op.

<a id="quixstreams.state.rocksdb.metadata"></a>

## quixstreams.state.rocksdb.metadata

<a id="quixstreams.state.rocksdb.transaction"></a>

## quixstreams.state.rocksdb.transaction

<a id="quixstreams.state.rocksdb.transaction.MAX_UINT64"></a>

#### MAX\_UINT64

18446744073709551615

<a id="quixstreams.state.rocksdb.transaction.RocksDBPartitionTransaction"></a>

### RocksDBPartitionTransaction

```python
class RocksDBPartitionTransaction(PartitionTransaction[bytes, Any])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/transaction.py#L158)

Default RocksDB transaction.

Implements the per-write TTL feature: every value written to the user-facing
``default`` column family is prefixed with an 8-byte big-endian millisecond
expiry stamp. A ``state.set(key, value)`` call (no ``ttl=``) writes the
sentinel ``SENTINEL_NEVER`` meaning "never expires". Non-sentinel writes
also emit a ``(expires_at || serialized_user_key)`` entry to the local-only
``__ttl_index__`` column family so the bounded sweep on every flush can
reclaim expired values.

Subclasses (e.g. ``WindowedRocksDBPartitionTransaction``,
``TimestampedPartitionTransaction``) opt out by setting
``_uses_ttl_stamps = False`` on their partition so writes bypass the
stamp / index machinery — those stores have their own retention model.

<a id="quixstreams.state.rocksdb.transaction.RocksDBPartitionTransaction.prepare"></a>

#### RocksDBPartitionTransaction.prepare

```python
@validate_transaction_status(PartitionTransactionStatus.STARTED)
def prepare(processed_offsets: Optional[dict[str, int]] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/transaction.py#L961)

Persist the counter, run the flush-time TTL detection / flip-or-reject

step (so the cache is stamped before the parent ``prepare()`` produces
changelog records from it), then delegate to the parent.

**Arguments**:

- `processed_offsets`: the dict with <topic: offset> of the latest processed message

<a id="quixstreams.state.rocksdb.cache"></a>

## quixstreams.state.rocksdb.cache

<a id="quixstreams.state.rocksdb"></a>

## quixstreams.state.rocksdb

<a id="quixstreams.state.rocksdb.types"></a>

## quixstreams.state.rocksdb.types

<a id="quixstreams.state.rocksdb.exceptions"></a>

## quixstreams.state.rocksdb.exceptions

<a id="quixstreams.state.rocksdb.exceptions.RocksDBOpenAborted"></a>

### RocksDBOpenAborted

```python
class RocksDBOpenAborted(StateError)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/exceptions.py#L15)

Raised when the open-retry loop is aborted because the application is
stopping, instead of sleeping through the remaining retries.

<a id="quixstreams.state.rocksdb.exceptions.RocksDBLockError"></a>

### RocksDBLockError

```python
class RocksDBLockError(StateError, PartitionAssignmentError)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/exceptions.py#L22)

Raised when a store cannot be opened because another process still holds
its ``LOCK`` file after all open retries.

Stores are opened when partitions are assigned, so it is also a
``PartitionAssignmentError``: the consumer always re-raises it and never
passes it to the ``on_consumer_error`` callback, as it did with the raw
RocksDB error before this class existed.

<a id="quixstreams.state.rocksdb.timestamped"></a>

## quixstreams.state.rocksdb.timestamped

<a id="quixstreams.state.rocksdb.timestamped.TimestampedPartitionTransaction"></a>

### TimestampedPartitionTransaction

```python
class TimestampedPartitionTransaction(RocksDBPartitionTransaction)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/timestamped.py#L37)

A partition-specific transaction handler for the `TimestampedStore`.

Provides timestamp-aware methods for querying key-value pairs
based on a timestamp, alongside standard transaction operations.
It interacts with both an in-memory update cache and the persistent RocksDB store.

<a id="quixstreams.state.rocksdb.timestamped.TimestampedPartitionTransaction.__init__"></a>

#### TimestampedPartitionTransaction.\_\_init\_\_

```python
def __init__(partition: "TimestampedStorePartition",
             dumps: DumpsFunc,
             loads: LoadsFunc,
             grace_ms: int,
             keep_duplicates: bool,
             changelog_producer: Optional[ChangelogProducer] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/timestamped.py#L46)

Initializes a new `TimestampedPartitionTransaction`.

**Arguments**:

- `partition`: The `TimestampedStorePartition` this transaction belongs to.
- `dumps`: The serialization function for keys/values.
- `loads`: The deserialization function for keys/values.
- `keep_duplicates`: Whether to collect all values for the same timestamp or just the latest.
- `changelog_producer`: Optional `ChangelogProducer` for recording changes.
- `grace_ms`: retention for the key in milliseconds

<a id="quixstreams.state.rocksdb.timestamped.TimestampedPartitionTransaction.get_latest"></a>

#### TimestampedPartitionTransaction.get\_latest

```python
@validate_transaction_status(PartitionTransactionStatus.STARTED)
def get_latest(timestamp: int, prefix: Any) -> Optional[Any]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/timestamped.py#L82)

Get the latest value for a prefix up to a given timestamp.

Searches both the transaction's update cache and the underlying RocksDB store
to find the value associated with the given `prefix` that has the highest
timestamp less than or equal to the provided `timestamp`.

The search considers both the update cache and the store. It returns the value
associated with the key that has the numerically largest timestamp less than
or equal to the provided `timestamp`. If multiple entries exist for the same
prefix across the cache and store within the valid time range, the one with
the highest timestamp is chosen.

**Arguments**:

- `timestamp`: The upper bound timestamp (inclusive) in milliseconds.
- `prefix`: The key prefix.

**Returns**:

The deserialized value if found, otherwise None.

<a id="quixstreams.state.rocksdb.timestamped.TimestampedPartitionTransaction.set_for_timestamp"></a>

#### TimestampedPartitionTransaction.set\_for\_timestamp

```python
@validate_transaction_status(PartitionTransactionStatus.STARTED)
def set_for_timestamp(timestamp: int, value: Any, prefix: Any) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/timestamped.py#L162)

Set a value for the timestamp.

This method acts as a proxy, passing the provided `timestamp` and `prefix`
to the parent `set` method. The parent method internally serializes these
into a combined key before storing the value in the update cache.

Additionally, it updates the minimum eligible timestamp for the given prefix
based on the `grace_ms`, which is used later during the flush process to
expire old data.

**Arguments**:

- `timestamp`: Timestamp associated with the value in milliseconds.
- `value`: The value to store.
- `prefix`: The key prefix.

<a id="quixstreams.state.rocksdb.timestamped.TimestampedPartitionTransaction.prepare"></a>

#### TimestampedPartitionTransaction.prepare

```python
@validate_transaction_status(PartitionTransactionStatus.STARTED)
def prepare(processed_offsets: Optional[dict[str, int]] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/timestamped.py#L188)

This method first calls `_expire()` to remove outdated entries based on

their timestamps and grace periods, then calls the parent class's
`prepare()` to prepare the transaction for flush.

**Arguments**:

- `processed_offsets`: the dict with <topic: offset> of the latest processed message

<a id="quixstreams.state.rocksdb.timestamped.TimestampedStorePartition"></a>

### TimestampedStorePartition

```python
class TimestampedStorePartition(RocksDBStorePartition)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/timestamped.py#L282)

Represents a single partition within a `TimestampedStore`.

This class is responsible for managing the state of one partition and creating
`TimestampedPartitionTransaction` instances to handle atomic operations for that partition.

Timestamped stores have their own retention model (``grace_ms``) and
opt out of the always-on per-write TTL stamp.

<a id="quixstreams.state.rocksdb.timestamped.TimestampedStore"></a>

### TimestampedStore

```python
class TimestampedStore(RocksDBStore)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/timestamped.py#L326)

A RocksDB-backed state store implementation that manages key-value pairs
associated with timestamps.

Uses `TimestampedStorePartition` to manage individual partitions.

<a id="quixstreams.state.rocksdb.open_deadline"></a>

## quixstreams.state.rocksdb.open\_deadline

<a id="quixstreams.state.rocksdb.open_deadline.OpenDeadline"></a>

### OpenDeadline

```python
class OpenDeadline()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/open_deadline.py#L7)

A tiny shared per-assign wall-clock budget for RocksDB opens.

Armed at the start of ``Application._on_assign`` and shared (like the
``stop_event``) with every store partition opened during that rebalance
callback, so the *total* serial open time across all contended partitions is
bounded. When the deadline is exceeded the open-retry loop stops and
re-raises the underlying lock error, keeping today's failure semantics but
triggering the restart sooner instead of overrunning ``max.poll.interval.ms``.

Disarmed outside a rebalance so opens elsewhere (e.g. sources) stay
unbounded. Uses a monotonic clock so it is immune to wall-clock changes.

<a id="quixstreams.state.rocksdb.open_deadline.OpenDeadline.arm"></a>

#### OpenDeadline.arm

```python
def arm(seconds: float) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/open_deadline.py#L25)

Start the budget: opens must finish within ``seconds`` from now.

<a id="quixstreams.state.rocksdb.open_deadline.OpenDeadline.disarm"></a>

#### OpenDeadline.disarm

```python
def disarm() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/open_deadline.py#L29)

Clear the budget; ``expired()`` is always ``False`` while disarmed.

<a id="quixstreams.state.rocksdb.open_deadline.OpenDeadline.expired"></a>

#### OpenDeadline.expired

```python
def expired() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/open_deadline.py#L33)

``True`` once the armed deadline has passed; ``False`` while disarmed.

<a id="quixstreams.state.rocksdb.open_deadline.OpenDeadline.remaining"></a>

#### OpenDeadline.remaining

```python
def remaining() -> Optional[float]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/rocksdb/open_deadline.py#L39)

Seconds left until the deadline, or ``None`` while disarmed. Used to
decide whether the next retry backoff would cross the deadline.

<a id="quixstreams.state.metadata"></a>

## quixstreams.state.metadata

<a id="quixstreams.state.memory.store"></a>

## quixstreams.state.memory.store

<a id="quixstreams.state.memory.store.MemoryStore"></a>

### MemoryStore

```python
class MemoryStore(Store)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/store.py#L15)

In-memory state store.

It keeps track of individual store partitions and provides access to the
partitions' transactions.

Requires a full state recovery for each partition on assignment.

<a id="quixstreams.state.memory.store.MemoryStore.__init__"></a>

#### MemoryStore.\_\_init\_\_

```python
def __init__(
        name: str,
        stream_id: Optional[str],
        changelog_producer_factory: Optional[ChangelogProducerFactory] = None,
        legacy_records_ttl: Optional[timedelta] = None,
        ttl_changelog_tombstones: bool = True,
        max_evictions_per_flush: int = _DEFAULT_MAX_EVICTIONS_PER_FLUSH,
        ttl_rollback: bool = False,
        ttl_force_flip: bool = False) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/store.py#L25)

**Arguments**:

- `name`: a unique store name
- `stream_id`: a topic name for this store
- `changelog_producer_factory`: a ChangelogProducerFactory instance
if using changelogs topics.
- `legacy_records_ttl`: uniform expiry for leftover legacy records
completed during a MIXED-changelog recovery (parity with
``RocksDBOptions.legacy_records_ttl``). Forwarded to each
``MemoryStorePartition``.
- `ttl_changelog_tombstones`: whether TTL evictions are produced to the
changelog as tombstones (parity with
``RocksDBOptions.ttl_changelog_tombstones``).
- `max_evictions_per_flush`: cap on TTL-driven evictions per flush
(parity with ``RocksDBOptions.max_evictions_per_flush``).
- `ttl_rollback`: operational rollback lever, the in-code surface of
``QUIXSTREAMS_STATE_TTL_ROLLBACK=1`` (parity with
``RocksDBOptions.ttl_rollback``). Forwarded to each
``MemoryStorePartition``, where it suppresses the cold provisional
v3.24.0 adopt on replay.
- `ttl_force_flip`: operational force-flip lever, the in-code surface
of ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP=1`` (parity with
``RocksDBOptions.ttl_force_flip``). Accepted for configuration
parity only -- it has no effect on this backend, which persists no
flip flag to repair. Mutually exclusive with ``ttl_rollback``.

<a id="quixstreams.state.memory.partition"></a>

## quixstreams.state.memory.partition

<a id="quixstreams.state.memory.partition.MemoryStorePartition"></a>

### MemoryStorePartition

```python
class MemoryStorePartition(StorePartition)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L100)

Class to access in-memory state.

Responsibilities:
 1. Recovering from changelog messages
 2. Creating transaction to interact with data
 3. Track partition state in-memory
 4. Maintaining the same per-write TTL machinery as
    :class:`quixstreams.state.rocksdb.RocksDBStorePartition` so dev/test
    workflows that switch between MemoryStore and RocksDBStore see
    identical semantics.

<a id="quixstreams.state.memory.partition.MemoryStorePartition.legacy_records_ttl"></a>

#### MemoryStorePartition.legacy\_records\_ttl

```python
@property
def legacy_records_ttl() -> Optional[timedelta]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L318)

Optional uniform expiry for leftover legacy records completed during a
MIXED-changelog recovery. Mirrors
``RocksDBStorePartition.legacy_records_ttl``. ``None`` = auto-finish at
the survivor-derived default.

<a id="quixstreams.state.memory.partition.MemoryStorePartition.ttl_changelog_tombstones"></a>

#### MemoryStorePartition.ttl\_changelog\_tombstones

```python
@property
def ttl_changelog_tombstones() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L328)

Whether TTL evictions are produced to the changelog as tombstones
(default ``True``) or kept local-only (``False``). Parity with
``RocksDBStorePartition.ttl_changelog_tombstones``.

<a id="quixstreams.state.memory.partition.MemoryStorePartition.write"></a>

#### MemoryStorePartition.write

```python
@_validate_partition_state()
def write(cache: PartitionTransactionCache,
          changelog_offset: Optional[int]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L389)

Write data to the state

**Arguments**:

- `cache`: The partition update cache
- `changelog_offset`: The changelog message offset of the data.

<a id="quixstreams.state.memory.partition.MemoryStorePartition.has_incomplete_ttl_migration"></a>

#### MemoryStorePartition.has\_incomplete\_ttl\_migration

```python
def has_incomplete_ttl_migration() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L447)

Memory mirror of ``RocksDBStorePartition.has_incomplete_ttl_migration``.
Always ``False``: the memory backend has no persistent on-disk
flip flag or durable pending census — every open re-recovers from the
changelog via a FULL replay (its stored offset is always ``None`` →
``OFFSET_BEGINNING``), so the offset-caught-up crash window that this
detects on RocksDB cannot arise. A MIXED changelog is therefore always
completed by the normal replay-driven :meth:`complete_recovery` path.

<a id="quixstreams.state.memory.partition.MemoryStorePartition.complete_recovery"></a>

#### MemoryStorePartition.complete\_recovery

```python
def complete_recovery() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L647)

Recovery-finalize hook, mirroring
:meth:`RocksDBStorePartition.complete_recovery` at the semantics level
(in-RAM dicts instead of CFs). There is **no reject branch** — the memory
backend never had one, and the migration is auto-finished.

Completes an interrupted legacy-TTL migration replayed from a MIXED
changelog: leftover legacy records landed VERBATIM during replay and were
censused into ``__ttl_backfill_pending__``; here they are stamped with a
uniform expiry, indexed, produced as header-true stamped records (so a
subsequent restore sees an all-stamped changelog and never re-enters
completion), and drained from the census.

- NOT ``_recovery_saw_stamped`` → all-legacy replay: discard the orphan
  pending census and no-op (hygiene parity).
- pending empty → all-stamped / fully migrated: no-op.
- else (MIXED) → stamp exactly the pending leftovers with:
    - ``legacy_records_ttl`` set → ``max(wallclock_now +
      legacy_records_ttl, survivor_evidence)`` (parity): the LATER of the
      two fully-formed EXPIRIES, so the leftovers expire WITH their
      stamped cohort rather than before it. The cohort term is already an
      expiry and is compared, never used as a base for another ttl;
    - absent → the survivor-derived expiry, or ``SENTINEL_NEVER``
      (never-expire) + a WARN in the all-expired fallback.

<a id="quixstreams.state.memory.partition.MemoryStorePartition.corroborate_adoption"></a>

#### MemoryStorePartition.corroborate\_adoption

```python
def corroborate_adoption() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L1514)

Adoption corroboration (memory parity of
``RocksDBStorePartition.corroborate_adoption``): a live ``ttl=`` write
confirms a provisional cold-adoption. Produce the durable migration-done
marker (changelog-first, confirm-or-raise), drop the provisional marker,
and lift the sweep guard. One-time per partition. Unlike the RocksDB
backend there is no value backup to discard — the memory backend never
keeps one (rollback is replay-suppression, not an in-lifetime restore).

<a id="quixstreams.state.memory.partition.MemoryStorePartition.get_changelog_offset"></a>

#### MemoryStorePartition.get\_changelog\_offset

```python
def get_changelog_offset() -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L1532)

Get offset that the changelog is up-to-date with.

**Returns**:

offset or `None` if there's no processed offset yet

<a id="quixstreams.state.memory.partition.MemoryStorePartition.write_changelog_offset"></a>

#### MemoryStorePartition.write\_changelog\_offset

```python
def write_changelog_offset(offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L1539)

Write a new changelog offset to the db.

To be used when we simply need to update the changelog offset without touching
the actual data.

**Arguments**:

- `offset`: new changelog offset

<a id="quixstreams.state.memory.partition.MemoryStorePartition.get"></a>

#### MemoryStorePartition.get

```python
@_validate_partition_state()
def get(key: bytes,
        cf_name: str = "default") -> Union[bytes, Literal[Marker.UNDEFINED]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L1551)

Get a key from the store

**Arguments**:

- `key`: a key encoded to `bytes`
- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

a value if the key is present in the store. Otherwise, `default`

<a id="quixstreams.state.memory.partition.MemoryStorePartition.exists"></a>

#### MemoryStorePartition.exists

```python
@_validate_partition_state()
def exists(key: bytes, cf_name: str = "default") -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L1564)

Check if a key is present in the store.

**Arguments**:

- `key`: a key encoded to `bytes`.
- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

`True` if the key is present, `False` otherwise.

<a id="quixstreams.state.memory.partition.MemoryStorePartition.sweep_expired_into_cache"></a>

#### MemoryStorePartition.sweep\_expired\_into\_cache

```python
def sweep_expired_into_cache(cache: PartitionTransactionCache,
                             staged_default_keys: set[bytes],
                             staged_ttl_index_keys: set[bytes]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L1708)

Prepare-time sweep on the ON path (parity with
``RocksDBStorePartition.sweep_expired_into_cache``).

Reads committed in-RAM state (``self._state``) and stages its deletes into
the transaction ``cache``: a main-CF eviction →
``cache.delete(user_key, cf_name="default")`` (base ``_prepare`` produces a
changelog tombstone AND ``write()`` applies the local delete); index-CF GC
→ ``cache.delete(index_key, cf_name=TTL_INDEX_CF_NAME)`` (local-only).

Unlike the OFF-path :meth:`_run_sweep` — which runs in ``write()`` AFTER the
cache is applied to ``self._state`` and so sees fresh writes — this scan
runs at prepare-time against COMMITTED state, so it takes the ``staged_*``
guard sets from the caller to preserve the `1129` same-flush protections
(never evict / GC a key this transaction just wrote). ``prefix=b""`` is
safe for every delete because staged keys are never handed to
``cache.delete``.

<a id="quixstreams.state.memory.partition.MemoryPartitionTransaction"></a>

### MemoryPartitionTransaction

```python
class MemoryPartitionTransaction(PartitionTransaction[bytes, Any])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L1811)

TTL-aware transaction for the in-memory store.

Mirrors :class:`quixstreams.state.rocksdb.RocksDBPartitionTransaction`
exactly except for the absence of a RocksDB write batch — writes go
straight to the parent's transaction cache.

<a id="quixstreams.state.memory.partition.MemoryPartitionTransaction.prepare"></a>

#### MemoryPartitionTransaction.prepare

```python
@validate_transaction_status(PartitionTransactionStatus.STARTED)
def prepare(processed_offsets: Optional[dict[str, int]] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/memory/partition.py#L2141)

Run flush-time TTL detection / flip-or-reject before delegating to
the parent's changelog production. See
``RocksDBPartitionTransaction.prepare`` for the design notes.

<a id="quixstreams.state.memory"></a>

## quixstreams.state.memory

<a id="quixstreams.state.recovery"></a>

## quixstreams.state.recovery

<a id="quixstreams.state.recovery.RecoveryPartition"></a>

### RecoveryPartition

```python
class RecoveryPartition()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L64)

A changelog topic partition mapped to a respective `StorePartition` with helper
methods to determine its current recovery status.

Since `StorePartition`s do recovery directly, it also handles recovery transactions.

<a id="quixstreams.state.recovery.RecoveryPartition.offset"></a>

#### RecoveryPartition.offset

```python
@property
def offset() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L116)

Get the changelog offset from the underlying `StorePartition`.

**Returns**:

changelog offset (int)

<a id="quixstreams.state.recovery.RecoveryPartition.needs_recovery_check"></a>

#### RecoveryPartition.needs\_recovery\_check

```python
@property
def needs_recovery_check() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L141)

Determine whether to attempt recovery for underlying `StorePartition`.

This does NOT mean that anything actually requires recovering.

<a id="quixstreams.state.recovery.RecoveryPartition.has_invalid_offset"></a>

#### RecoveryPartition.has\_invalid\_offset

```python
@property
def has_invalid_offset() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L164)

Determine if the current changelog offset stored in state is invalid.

<a id="quixstreams.state.recovery.RecoveryPartition.increment_invalid_offset_count"></a>

#### RecoveryPartition.increment\_invalid\_offset\_count

```python
def increment_invalid_offset_count() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L181)

Increment the counter for consecutive invalid offset attempts.
Returns the new count.

<a id="quixstreams.state.recovery.RecoveryPartition.reset_invalid_offset_count"></a>

#### RecoveryPartition.reset\_invalid\_offset\_count

```python
def reset_invalid_offset_count()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L189)

Reset the invalid offset counter when a valid position is obtained.

<a id="quixstreams.state.recovery.RecoveryPartition.invalid_offset_count"></a>

#### RecoveryPartition.invalid\_offset\_count

```python
@property
def invalid_offset_count() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L197)

Get the number of consecutive invalid offset attempts.

<a id="quixstreams.state.recovery.RecoveryPartition.last_valid_position_time"></a>

#### RecoveryPartition.last\_valid\_position\_time

```python
@property
def last_valid_position_time() -> Optional[float]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L204)

Get the time when a valid position was last obtained.

<a id="quixstreams.state.recovery.RecoveryPartition.recover_from_changelog_message"></a>

#### RecoveryPartition.recover\_from\_changelog\_message

```python
def recover_from_changelog_message(
        changelog_message: SuccessfulConfluentKafkaMessageProto)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L210)

Recover the StorePartition using a message read from its respective changelog.

The actual update may be skipped when both conditions are met:

- The changelog message has headers with the processed message offset.
- This processed offsets are larger than the latest committed offsets
    for the same topic-partitions.

This way the state does not apply the state changes for not-yet-committed
messages and improves the state consistency guarantees.

**Arguments**:

- `changelog_message`: An instance of `confluent_kafka.Message`

<a id="quixstreams.state.recovery.RecoveryPartition.complete_recovery"></a>

#### RecoveryPartition.complete\_recovery

```python
def complete_recovery()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L289)

Finalize recovery for the underlying `StorePartition`.

Called once by the recovery manager after this partition has reached its
changelog high-watermark and before it is unassigned / handed to live
processing. Delegates to ``StorePartition.complete_recovery`` (a no-op on
the base class; both the RocksDB and memory backends override it to
complete an interrupted legacy-TTL migration).

<a id="quixstreams.state.recovery.RecoveryPartition.set_recovery_consume_position"></a>

#### RecoveryPartition.set\_recovery\_consume\_position

```python
def set_recovery_consume_position(offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L301)

Update the recovery partition with the consumer's position (whenever

an empty poll is returned during recovery).

It is possible that it may be set more than once.

**Arguments**:

- `offset`: the consumer's current read position of the changelog

<a id="quixstreams.state.recovery.ChangelogProducerFactory"></a>

### ChangelogProducerFactory

```python
class ChangelogProducerFactory()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L333)

Generates ChangelogProducers, which produce changelog messages to a StorePartition.

<a id="quixstreams.state.recovery.ChangelogProducerFactory.__init__"></a>

#### ChangelogProducerFactory.\_\_init\_\_

```python
def __init__(changelog_name: str,
             producer: InternalProducer,
             migration_producer: Optional[InternalProducer] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L338)

**Arguments**:

- `changelog_name`: changelog topic name
- `producer`: a InternalProducer (not shared with `Application` instance)
- `migration_producer`: an optional dedicated NON-transactional
InternalProducer for legacy-TTL migration / backfill records only.
Supplied only when the app runs
exactly-once — see :class:`ChangelogProducer`. ``None`` otherwise.

**Returns**:

a ChangelogWriter instance

<a id="quixstreams.state.recovery.ChangelogProducerFactory.get_partition_producer"></a>

#### ChangelogProducerFactory.get\_partition\_producer

```python
def get_partition_producer(partition_num) -> "ChangelogProducer"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L358)

Generate a ChangelogProducer for producing to a specific partition number

(and thus StorePartition).

**Arguments**:

- `partition_num`: source topic partition number

<a id="quixstreams.state.recovery.ChangelogProducer"></a>

### ChangelogProducer

```python
class ChangelogProducer()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L373)

Generated for a `StorePartition` to produce state changes to its respective
kafka changelog partition.

<a id="quixstreams.state.recovery.ChangelogProducer.__init__"></a>

#### ChangelogProducer.\_\_init\_\_

```python
def __init__(changelog_name: str,
             partition: int,
             producer: InternalProducer,
             migration_producer: Optional[InternalProducer] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L379)

**Arguments**:

- `changelog_name`: A changelog topic name
- `partition`: source topic partition number
- `producer`: an InternalProducer (not shared with `Application` instance)
- `migration_producer`: an optional dedicated NON-transactional
InternalProducer used ONLY for legacy-TTL migration / backfill records.
It is set only when the app runs
exactly-once: the main ``producer`` is then transactional, so a
``flush()`` does NOT make records durable until the checkpoint
transaction commits — but the migration paths write local RocksDB
state immediately after producing each chunk and rely on the
changelog-first invariant (produced+flushed == durable BEFORE the
local write). Routing migration records through a non-transactional
producer restores ``flush()==durable`` so a crash before the
transaction commits cannot leave local stamps + resume ledger ahead of
an aborted (never-republished) changelog record. When ``None``
(non-exactly-once) migration records fall back to the main producer,
which is already non-transactional. NORMAL changelog production is
never routed here.

<a id="quixstreams.state.recovery.ChangelogProducer.produce"></a>

#### ChangelogProducer.produce

```python
def produce(key: bytes,
            value: Optional[bytes] = None,
            headers: Optional[Headers] = None,
            migration: bool = False,
            on_delivery: Optional[Callable] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L427)

Produce a message to a changelog topic partition.

**Arguments**:

- `key`: message key (same as state key, including prefixes)
- `value`: message value (same as state value)
- `headers`: message headers (includes column family info)
- `migration`: route through the dedicated non-transactional migration
producer when configured. Set only by the legacy-TTL
backfill / recovery-completion / done-marker sites; normal changelog
production leaves it ``False``.
- `on_delivery`: optional per-record delivery callback, chained with the
producer's internal callback (never replacing it). The legacy-TTL
migration sites pass a per-partition ack counter so the backfill flush
stall detector measures THIS partition's outstanding records rather
than the shared producer's global queue depth.

<a id="quixstreams.state.recovery.RecoveryManager"></a>

### RecoveryManager

```python
class RecoveryManager()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L464)

Manages all consumer-related aspects of recovery, including:
    - assigning/revoking, pausing/resuming topic partitions (especially changelogs)
    - consuming changelog messages until state is updated fully.

Also tracks/manages `RecoveryPartitions`, which are assigned/tracked only if
recovery for that changelog partition is required.

Recovery is attempted from the `Application` after any new partition assignment.

<a id="quixstreams.state.recovery.RecoveryManager.partitions"></a>

#### RecoveryManager.partitions

```python
@property
def partitions() -> Dict[int, Dict[str, RecoveryPartition]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L500)

Returns a mapping of assigned RecoveryPartitions in the following format:
{<partition>: {<store_name>: <RecoveryPartition>}}

<a id="quixstreams.state.recovery.RecoveryManager.has_assignments"></a>

#### RecoveryManager.has\_assignments

```python
@property
def has_assignments() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L508)

Whether the Application has assigned RecoveryPartitions

**Returns**:

has assignments, as bool

<a id="quixstreams.state.recovery.RecoveryManager.recovering"></a>

#### RecoveryManager.recovering

```python
@property
def recovering() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L517)

Whether the Application is currently recovering

**Returns**:

is recovering, as bool

<a id="quixstreams.state.recovery.RecoveryManager.register_changelog"></a>

#### RecoveryManager.register\_changelog

```python
def register_changelog(stream_id: Optional[str], store_name: str,
                       topic_config: TopicConfig) -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L525)

Register a changelog Topic with the TopicManager.

**Arguments**:

- `stream_id`: stream id
- `store_name`: name of the store
- `topic_config`: a TopicConfig to use

<a id="quixstreams.state.recovery.RecoveryManager.do_recovery"></a>

#### RecoveryManager.do\_recovery

```python
def do_recovery()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L544)

If there are any active RecoveryPartitions, do a recovery procedure.

After, will resume normal `Application` processing.

<a id="quixstreams.state.recovery.RecoveryManager.resume_reassigned_data_partitions"></a>

#### RecoveryManager.resume\_reassigned\_data\_partitions

```python
def resume_reassigned_data_partitions(
        partitions: List[ConfluentPartition]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L647)

Resume data partitions still paused from a previous recovery generation.

`assign_partition` resumes recovery-paused data partitions, but it only runs
when a rebalance assigns at least one stateful store partition. A partition
paused by recovery can be revoked and later reassigned in a rebalance that
brings no stateful partition to this consumer (e.g. only stateless topics),
in which case `assign_partition` never runs and the partition would stay
paused indefinitely. Application calls this on every assignment to cover it.

Skipped while a recovery is pending (`has_assignments`) or running
(`self._running`): those pauses are intentional and get resumed by
`do_recovery`/`assign_partition`. The `self._running` half matters when a
rebalance revokes the last recovering partition, which empties
`_recovery_partitions` while the loop is still on its way out.

<a id="quixstreams.state.recovery.RecoveryManager.pause_assigned_data_partitions"></a>

#### RecoveryManager.pause\_assigned\_data\_partitions

```python
def pause_assigned_data_partitions(
        partitions: List[ConfluentPartition]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L670)

Pause the data partitions of a fresh assignment while recovery is running.

`Consumer.assign()` resets the paused state of every partition in the new
assignment, so a rebalance landing mid-recovery (this runs from the
assignment callback fired inside `_recovery_loop`'s `poll`) un-pauses the
data partitions recovery paused. Any of them would then feed source-topic
messages into the recovery loop. Partitions with no stateful store never
reach `assign_partition`, so that is not enough to re-pause them.

No-op unless a recovery loop is running; `do_recovery` resumes every
non-changelog partition of the assignment when the loop finishes.

**Arguments**:

- `partitions`: the topic partitions just assigned to the consumer

<a id="quixstreams.state.recovery.RecoveryManager.assign_partition"></a>

#### RecoveryManager.assign\_partition

```python
def assign_partition(topic: Optional[str], partition: int,
                     committed_offsets: dict[str, int],
                     store_partitions: Dict[str, StorePartition])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L735)

Assigns `StorePartition`s (as `RecoveryPartition`s) ONLY IF recovery required.

Pauses active consumer partitions as needed.

When a rebalance calls this while a recovery is already running, the newly
added changelog partitions are also seeked+resumed so the running recovery
loop can consume them, every assigned data partition is (re-)paused
regardless of whether this call produced a `RecoveryPartition`, and data
partitions paused for recovery stay paused (`do_recovery` resumes them
once the loop finishes).

<a id="quixstreams.state.recovery.RecoveryManager.revoke_partition"></a>

#### RecoveryManager.revoke\_partition

```python
def revoke_partition(partition_num: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/recovery.py#L862)

revoke ALL StorePartitions (across all Stores) for a given partition number

**Arguments**:

- `partition_num`: partition number of source topic

<a id="quixstreams.state"></a>

## quixstreams.state

<a id="quixstreams.state.types"></a>

## quixstreams.state.types

<a id="quixstreams.state.types.WindowDetail"></a>

#### WindowDetail

(start, end), aggregated, store prefix

<a id="quixstreams.state.types.ExpiredWindowDetail"></a>

#### ExpiredWindowDetail

(start, end), aggregated, collected, store prefix

<a id="quixstreams.state.types.WindowedState"></a>

### WindowedState

```python
class WindowedState(Protocol[K, V])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L19)

A windowed state to be provided into `StreamingDataFrame` window functions.

<a id="quixstreams.state.types.WindowedState.get"></a>

#### WindowedState.get

```python
def get(key: K, default: Optional[V] = None) -> Optional[V]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L30)

Get the value for key if key is present in the state, else default

**Arguments**:

- `key`: key
- `default`: default value to return if the key is not found

**Returns**:

value or None if the key is not found and `default` is not provided

<a id="quixstreams.state.types.WindowedState.set"></a>

#### WindowedState.set

```python
def set(key: K, value: V)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L40)

Set value for the key.

**Arguments**:

- `key`: key
- `value`: value

<a id="quixstreams.state.types.WindowedState.delete"></a>

#### WindowedState.delete

```python
def delete(key: K)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L48)

Delete value for the key.

This function always returns `None`, even if value is not found.

**Arguments**:

- `key`: key

<a id="quixstreams.state.types.WindowedState.exists"></a>

#### WindowedState.exists

```python
def exists(key: K) -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L57)

Check if the key exists in state.

**Arguments**:

- `key`: key

**Returns**:

True if key exists, False otherwise

<a id="quixstreams.state.types.WindowedState.get_window"></a>

#### WindowedState.get\_window

```python
def get_window(start_ms: int,
               end_ms: int,
               default: Optional[V] = None) -> Optional[V]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L71)

Get the value of the window defined by `start` and `end` timestamps

if the window is present in the state, else default

**Arguments**:

- `start_ms`: start of the window in milliseconds
- `end_ms`: end of the window in milliseconds
- `default`: default value to return if the key is not found

**Returns**:

value or None if the key is not found and `default` is not provided

<a id="quixstreams.state.types.WindowedState.update_window"></a>

#### WindowedState.update\_window

```python
def update_window(start_ms: int, end_ms: int, value: V, timestamp_ms: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L85)

Set a value for the window.

This method will also update the latest observed timestamp in state partition
using the provided `timestamp_ms`.

**Arguments**:

- `start_ms`: start of the window in milliseconds
- `end_ms`: end of the window in milliseconds
- `value`: value of the window
- `timestamp_ms`: current message timestamp in milliseconds

<a id="quixstreams.state.types.WindowedState.add_to_collection"></a>

#### WindowedState.add\_to\_collection

```python
def add_to_collection(value: V, id: Optional[int]) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L105)

Collect a value for collection-type window aggregations.

This method is used internally by collection windows (created using
.collect()) to store individual values. These values are later combined
during window expiration.

**Arguments**:

- `value`: value to be collected
- `id`: current message ID, for example timestamp in milliseconds, does not have to be unique.

**Returns**:

the message ID, auto-generated if not provided

<a id="quixstreams.state.types.WindowedState.get_from_collection"></a>

#### WindowedState.get\_from\_collection

```python
def get_from_collection(start: int, end: int) -> list[V]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L120)

Return all values from a collection-type window aggregation.

**Arguments**:

- `start`: starting id of values to fetch (inclusive)
- `end`: end id of values to fetch (exclusive)

<a id="quixstreams.state.types.WindowedState.delete_from_collection"></a>

#### WindowedState.delete\_from\_collection

```python
def delete_from_collection(end: int, *, start: Optional[int] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L129)

Delete collected values with id less than end.

This method maintains a deletion index to track progress and avoid
re-scanning previously deleted values. It:
1. Retrieves the last deleted id from the cache
2. Scans values from last deleted id up to end
3. Updates the deletion index with the latest deleted id

**Arguments**:

- `end`: Delete values with id less than this value

<a id="quixstreams.state.types.WindowedState.get_latest_timestamp"></a>

#### WindowedState.get\_latest\_timestamp

```python
def get_latest_timestamp() -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L143)

Get the latest observed timestamp for the current state partition.

Use this timestamp to determine if the arriving event is late and should be
discarded from the processing.

**Returns**:

latest observed event timestamp in milliseconds

<a id="quixstreams.state.types.WindowedState.expire_windows"></a>

#### WindowedState.expire\_windows

```python
def expire_windows(
        max_start_time: int,
        delete: bool = True,
        collect: bool = False,
        end_inclusive: bool = False) -> Iterable[ExpiredWindowDetail[V]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L154)

Get all expired windows from RocksDB up to the specified `max_start_time` timestamp.

This method marks the latest found window as expired in the expiration index,
so consecutive calls may yield different results for the same "latest timestamp".

**Arguments**:

- `max_start_time`: The timestamp up to which windows are considered expired, inclusive.
- `delete`: If True, expired windows will be deleted.
- `collect`: If True, values will be collected into windows.
- `end_inclusive`: If True, the end of the window will be inclusive.
Relevant only together with `collect=True`.

**Returns**:

A sorted list of tuples in the format `((start, end), value)`.

<a id="quixstreams.state.types.WindowedState.delete_windows"></a>

#### WindowedState.delete\_windows

```python
def delete_windows(max_start_time: int, delete_values: bool) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L176)

Delete windows from RocksDB up to the specified `max_start_time` timestamp.

This method removes all window entries that have a start time less than or equal
to the given `max_start_time`. It ensures that expired data is cleaned up
efficiently without affecting unexpired windows.

**Arguments**:

- `max_start_time`: The timestamp up to which windows should be deleted, inclusive.
- `delete_values`: If True, values with timestamps less than max_start_time
will be deleted, as they can no longer belong to any active window.

<a id="quixstreams.state.types.WindowedState.delete_window"></a>

#### WindowedState.delete\_window

```python
def delete_window(start_ms: int, end_ms: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L190)

Delete a specific window from the state store.

This method removes a single window entry with the specified start and end timestamps.

**Arguments**:

- `start_ms`: The start timestamp of the window to delete
- `end_ms`: The end timestamp of the window to delete

<a id="quixstreams.state.types.WindowedState.get_windows"></a>

#### WindowedState.get\_windows

```python
def get_windows(start_from_ms: int,
                start_to_ms: int,
                backwards: bool = False) -> list[WindowDetail[V]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L201)

Get all windows that start between "start_from_ms" and "start_to_ms".

**Arguments**:

- `start_from_ms`: The minimal window start time, exclusive.
- `start_to_ms`: The maximum window start time, inclusive.
- `backwards`: If True, yields windows in reverse order.

**Returns**:

A sorted list of tuples in the format `((start, end), value)`.

<a id="quixstreams.state.types.WindowedState.iter_windows"></a>

#### WindowedState.iter\_windows

```python
def iter_windows(start_from_ms: int = 0,
                 start_to_ms: Optional[int] = None,
                 backwards: bool = False) -> Iterator[WindowDetail[V]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L214)

Lazily iterate over the windows of the current message key, ordered by

window start.

Unlike `get_windows()`, the lower bound is **inclusive**, the upper bound
is optional, and the result is a generator rather than a materialised list.

**Arguments**:

- `start_from_ms`: The minimal window start time, inclusive.
- `start_to_ms`: The maximum window start time, inclusive.
`None` means unbounded.
- `backwards`: If True, yields windows from the greatest start down.

**Returns**:

An iterator of tuples in the format `((start, end), value, prefix)`.

<a id="quixstreams.state.types.WindowedState.get_expiry_checkpoint"></a>

#### WindowedState.get\_expiry\_checkpoint

```python
def get_expiry_checkpoint() -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L235)

Get the start timestamp of the last expired window for the current message
key, or `None` if no window has expired yet.

<a id="quixstreams.state.types.WindowedState.set_expiry_checkpoint"></a>

#### WindowedState.set\_expiry\_checkpoint

```python
def set_expiry_checkpoint(timestamp_ms: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L242)

Store the start timestamp of the last expired window for the current

message key.

**Arguments**:

- `timestamp_ms`: the start timestamp of the last expired window.

<a id="quixstreams.state.types.WindowedPartitionTransaction"></a>

### WindowedPartitionTransaction

```python
class WindowedPartitionTransaction(Protocol[K, V])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L252)

<a id="quixstreams.state.types.WindowedPartitionTransaction.failed"></a>

#### WindowedPartitionTransaction.failed

```python
@property
def failed() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L254)

Return `True` if transaction failed to update data at some point.

Failed transactions cannot be re-used.

**Returns**:

bool

<a id="quixstreams.state.types.WindowedPartitionTransaction.completed"></a>

#### WindowedPartitionTransaction.completed

```python
@property
def completed() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L264)

Return `True` if transaction is successfully completed.

Completed transactions cannot be re-used.

**Returns**:

bool

<a id="quixstreams.state.types.WindowedPartitionTransaction.prepared"></a>

#### WindowedPartitionTransaction.prepared

```python
@property
def prepared() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L274)

Return `True` if transaction is prepared completed.

Prepared transactions cannot receive new updates, but can be flushed.

**Returns**:

bool

<a id="quixstreams.state.types.WindowedPartitionTransaction.prepare"></a>

#### WindowedPartitionTransaction.prepare

```python
def prepare(processed_offsets: Optional[dict[str, int]])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L283)

Produce changelog messages to the changelog topic for all changes accumulated

in this transaction and prepare transcation to flush its state to the state
store.

After successful `prepare()`, the transaction status is changed to PREPARED,
and it cannot receive updates anymore.

If changelog is disabled for this application, no updates will be produced
to the changelog topic.

**Arguments**:

- `processed_offsets`: the dict with <topic: offset> of
the latest processed message in the current partition

<a id="quixstreams.state.types.WindowedPartitionTransaction.key_from_prefix"></a>

#### WindowedPartitionTransaction.key\_from\_prefix

```python
def key_from_prefix(prefix: bytes, message_key: Any) -> Any
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L301)

Reverse `as_state()`: map a store prefix back to the message key.

**Arguments**:

- `prefix`: a store prefix, e.g. as yielded by `expire_all_windows()`
- `message_key`: the key of the record being processed. Only its type
is read: `as_state()` stores `bytes` keys verbatim and serializes
every other key.

**Returns**:

the message key the prefix was built from

<a id="quixstreams.state.types.WindowedPartitionTransaction.get_window"></a>

#### WindowedPartitionTransaction.get\_window

```python
def get_window(start_ms: int,
               end_ms: int,
               prefix: bytes,
               default: Optional[V] = None) -> Optional[V]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L313)

Get the value of the window defined by `start` and `end` timestamps

if the window is present in the state, else default

**Arguments**:

- `start_ms`: start of the window in milliseconds
- `end_ms`: end of the window in milliseconds
- `prefix`: a key prefix
- `default`: default value to return if the key is not found

**Returns**:

value or None if the key is not found and `default` is not provided

<a id="quixstreams.state.types.WindowedPartitionTransaction.update_window"></a>

#### WindowedPartitionTransaction.update\_window

```python
def update_window(start_ms: int, end_ms: int, value: V, timestamp_ms: int,
                  prefix: bytes)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L332)

Set a value for the window.

This method will also update the latest observed timestamp in state partition
using the provided `timestamp`.

**Arguments**:

- `start_ms`: start of the window in milliseconds
- `end_ms`: end of the window in milliseconds
- `value`: value of the window
- `timestamp_ms`: current message timestamp in milliseconds
- `prefix`: a key prefix

<a id="quixstreams.state.types.WindowedPartitionTransaction.add_to_collection"></a>

#### WindowedPartitionTransaction.add\_to\_collection

```python
def add_to_collection(value: V, id: Optional[int]) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L349)

Collect a value for collection-type window aggregations.

This method is used internally by collection windows (created using
.collect()) to store individual values. These values are later combined
during window expiration.

**Arguments**:

- `value`: value to be collected
- `id`: current message ID (for example, timestamp in milliseconds)

**Returns**:

the message ID, auto-generated if not provided

<a id="quixstreams.state.types.WindowedPartitionTransaction.get_from_collection"></a>

#### WindowedPartitionTransaction.get\_from\_collection

```python
def get_from_collection(start: int, end: int) -> list[V]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L364)

Return all values from a collection-type window aggregation.

**Arguments**:

- `start`: starting id of values to fetch (inclusive)
- `end`: end id of values to fetch (exclusive)

<a id="quixstreams.state.types.WindowedPartitionTransaction.delete_from_collection"></a>

#### WindowedPartitionTransaction.delete\_from\_collection

```python
def delete_from_collection(end: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L373)

Delete collected values with id less than end.

This method maintains a deletion index to track progress and avoid
re-scanning previously deleted values. It:
1. Retrieves the last deleted id from the cache
2. Scans values from last deleted id up to end
3. Updates the deletion index with the latest deleted id

**Arguments**:

- `end`: Delete values with id less than this value

<a id="quixstreams.state.types.WindowedPartitionTransaction.get_latest_timestamp"></a>

#### WindowedPartitionTransaction.get\_latest\_timestamp

```python
def get_latest_timestamp(prefix: bytes) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L387)

Get the latest observed timestamp for the current state prefix

(same as message key).

Use this timestamp to determine if the arriving event is late and should be
discarded from the processing.

**Returns**:

latest observed event timestamp in milliseconds

<a id="quixstreams.state.types.WindowedPartitionTransaction.get_latest_expired"></a>

#### WindowedPartitionTransaction.get\_latest\_expired

```python
def get_latest_expired(prefix: bytes) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L399)

Get the latest expired timestamp for the current state prefix

(same as message key).

Use this timestamp to determine if the arriving event is late and should be
discarded from the processing.

**Returns**:

latest expired timestamp in milliseconds

<a id="quixstreams.state.types.WindowedPartitionTransaction.expire_windows"></a>

#### WindowedPartitionTransaction.expire\_windows

```python
def expire_windows(
        max_start_time: int,
        prefix: bytes,
        delete: bool = True,
        collect: bool = False,
        end_inclusive: bool = False) -> Iterable[ExpiredWindowDetail[V]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L411)

Get all expired windows with a set prefix from RocksDB up to the specified `max_start_time` timestamp.

This method marks the latest found window as expired in the expiration index,
so consecutive calls may yield different results for the same "latest timestamp".

**Arguments**:

- `max_start_time`: The timestamp up to which windows are considered expired, inclusive.
- `prefix`: The key prefix for filtering windows.
- `delete`: If True, expired windows will be deleted.
- `collect`: If True, values will be collected into windows.
- `end_inclusive`: If True, the end of the window will be inclusive.
Relevant only together with `collect=True`.

**Returns**:

A sorted list of tuples in the format `((start, end), value)`.

<a id="quixstreams.state.types.WindowedPartitionTransaction.expire_all_windows"></a>

#### WindowedPartitionTransaction.expire\_all\_windows

```python
def expire_all_windows(max_end_time: int,
                       step_ms: int,
                       delete: bool = True,
                       collect: bool = False,
                       offset_ms: int = 0) -> Iterable[ExpiredWindowDetail[V]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L435)

Get all expired windows for all prefix from RocksDB up to the specified `max_start_time` timestamp.

This method marks the latest found window as expired in the expiration index,
so consecutive calls may yield different results for the same "latest timestamp".

**Arguments**:

- `max_end_time`: The timestamp up to which windows are considered expired, inclusive.
- `delete`: If True, expired windows will be deleted.
- `collect`: If True, values will be collected into windows.
- `offset_ms`: Window ends are `offset_ms` past a multiple of `step_ms`.

<a id="quixstreams.state.types.WindowedPartitionTransaction.delete_window"></a>

#### WindowedPartitionTransaction.delete\_window

```python
def delete_window(start_ms: int, end_ms: int, prefix: bytes) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L456)

Delete a single window defined by start and end timestamps.

**Arguments**:

- `start_ms`: start of the window in milliseconds
- `end_ms`: end of the window in milliseconds
- `prefix`: a key prefix

<a id="quixstreams.state.types.WindowedPartitionTransaction.delete_windows"></a>

#### WindowedPartitionTransaction.delete\_windows

```python
def delete_windows(max_start_time: int, delete_values: bool,
                   prefix: bytes) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L466)

Delete windows from RocksDB up to the specified `max_start_time` timestamp.

This method removes all window entries that have a start time less than or equal
to the given `max_start_time`. It ensures that expired data is cleaned up
efficiently without affecting unexpired windows.

**Arguments**:

- `max_start_time`: The timestamp up to which windows should be deleted, inclusive.
- `delete_values`: If True, values with timestamps less than max_start_time
will be deleted, as they can no longer belong to any active window.
- `prefix`: The key prefix used to identify and filter relevant windows.

<a id="quixstreams.state.types.WindowedPartitionTransaction.get_windows"></a>

#### WindowedPartitionTransaction.get\_windows

```python
def get_windows(start_from_ms: int,
                start_to_ms: int,
                prefix: bytes,
                backwards: bool = False) -> list[WindowDetail[V]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L483)

Get all windows that start between "start_from_ms" and "start_to_ms"

within the specified prefix.

**Arguments**:

- `start_from_ms`: The minimal window start time, exclusive.
- `start_to_ms`: The maximum window start time, inclusive.
- `prefix`: The key prefix for filtering windows.
- `backwards`: If True, yields windows in reverse order.

**Returns**:

A sorted list of tuples in the format `((start, end), value)`.

<a id="quixstreams.state.types.WindowedPartitionTransaction.iter_windows"></a>

#### WindowedPartitionTransaction.iter\_windows

```python
def iter_windows(prefix: bytes,
                 start_from_ms: int = 0,
                 start_to_ms: Optional[int] = None,
                 backwards: bool = False) -> Iterator[WindowDetail[V]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L502)

Lazily iterate over the windows of `prefix`, ordered by window start.

Unlike `get_windows()`, the lower bound is **inclusive**, the upper bound
is optional, and the result is a generator rather than a materialised list.

**Arguments**:

- `prefix`: The key prefix for filtering windows.
- `start_from_ms`: The minimal window start time, inclusive.
- `start_to_ms`: The maximum window start time, inclusive.
`None` means unbounded.
- `backwards`: If True, yields windows from the greatest start down.

**Returns**:

An iterator of tuples in the format `((start, end), value, prefix)`.

<a id="quixstreams.state.types.WindowedPartitionTransaction.iter_prefixes"></a>

#### WindowedPartitionTransaction.iter\_prefixes

```python
def iter_prefixes(cf_name: str = "default") -> Iterator[bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L524)

Yield each distinct message-key prefix present in the store, in key order.

Cheaper than `keys()` when only the set of prefixes is needed: no value is
deserialized and the result is deduplicated as it streams.

**Arguments**:

- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

An iterator of prefixes

<a id="quixstreams.state.types.WindowedPartitionTransaction.get_partition_timestamp"></a>

#### WindowedPartitionTransaction.get\_partition\_timestamp

```python
def get_partition_timestamp() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L536)

Get the maximum event timestamp observed across the whole partition,
or 0 if nothing has been observed yet.

<a id="quixstreams.state.types.WindowedPartitionTransaction.advance_partition_timestamp"></a>

#### WindowedPartitionTransaction.advance\_partition\_timestamp

```python
def advance_partition_timestamp(timestamp_ms: int) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L543)

Monotonically raise the partition-wide watermark and return its new value.

**Arguments**:

- `timestamp_ms`: the event timestamp of the message being processed.

**Returns**:

`max(timestamp_ms, previous watermark)`.

<a id="quixstreams.state.types.WindowedPartitionTransaction.get_expiry_checkpoint"></a>

#### WindowedPartitionTransaction.get\_expiry\_checkpoint

```python
def get_expiry_checkpoint(prefix: bytes = b"") -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L552)

Get the expiry cursor stored for `prefix`, or `None` when unset.

For a message-key prefix it is the start of the last expired window; for
the empty prefix it is the partition-wide expiry checkpoint.

**Arguments**:

- `prefix`: The key prefix. Default - the partition-wide slot.

<a id="quixstreams.state.types.WindowedPartitionTransaction.set_expiry_checkpoint"></a>

#### WindowedPartitionTransaction.set\_expiry\_checkpoint

```python
def set_expiry_checkpoint(timestamp_ms: int, prefix: bytes = b"") -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L563)

Persist the expiry cursor for `prefix`. See `get_expiry_checkpoint`.

**Arguments**:

- `timestamp_ms`: the cursor value to store.
- `prefix`: The key prefix. Default - the partition-wide slot.

<a id="quixstreams.state.types.WindowedPartitionTransaction.keys"></a>

#### WindowedPartitionTransaction.keys

```python
def keys(cf_name: str = "default") -> Iterable[bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L572)

Iterate over all keys in the store.

Addition and deletion of keys during iteration is not supported.

**Arguments**:

- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

An iterable of keys

<a id="quixstreams.state.types.WindowedPartitionTransaction.flush"></a>

#### WindowedPartitionTransaction.flush

```python
def flush(processed_offset: Optional[int] = None,
          changelog_offset: Optional[int] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L583)

Flush the recent updates to the storage.

**Arguments**:

- `processed_offset`: offset of the last processed message, optional.
- `changelog_offset`: offset of the last produced changelog message,
optional.

<a id="quixstreams.state.types.WindowedPartitionTransaction.changelog_topic_partition"></a>

#### WindowedPartitionTransaction.changelog\_topic\_partition

```python
@property
def changelog_topic_partition() -> Optional[Tuple[str, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L597)

Return the changelog topic-partition for the StorePartition of this transaction.

Returns `None` if changelog_producer is not provided.

**Returns**:

(topic, partition) or None

<a id="quixstreams.state.types.PartitionRecoveryTransaction"></a>

### PartitionRecoveryTransaction

```python
class PartitionRecoveryTransaction(Protocol)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L611)

A class for managing recovery for a StorePartition from a changelog message

<a id="quixstreams.state.types.PartitionRecoveryTransaction.flush"></a>

#### PartitionRecoveryTransaction.flush

```python
def flush()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/types.py#L618)

Flush the recovery update to the storage.

<a id="quixstreams.state.exceptions"></a>

## quixstreams.state.exceptions

<a id="quixstreams.state.exceptions.IncompatibleStateStoreError"></a>

### IncompatibleStateStoreError

```python
class IncompatibleStateStoreError(StateError)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/exceptions.py#L31)

Raised when a TTL-aware state store cannot be opened or advanced safely.

(The original "reject a populated legacy store on the first ``ttl=`` write"
use was removed when it was replaced with an automatic legacy
backfill; two distinct situations remain.)

1. **Format-version incompatibility** (``_enforce_format_version``). A store
   already flipped into TTL mode must carry a format-version marker at least
   as new as the running version. If the marker is missing, or was written
   by an older on-disk layout, the store cannot be read safely. Operator
   action: stop the application, delete the affected state directory, and
   restart — recovery rebuilds the partition from the changelog topic.

2. **Framework-invariant guard** (``_legacy_expiry_from_ttl_ms``). A
   should-be-unreachable condition at flip time — no event-time high-water,
   or no recorded ``ttl=`` duration for the triggering batch — that the
   ``state.set(..., ttl=...)`` validation should already have prevented. It
   signals a framework bug (not operator misconfiguration) and is raised
   rather than inventing a wall-clock expiry.

<a id="quixstreams.state.exceptions.StateMigrationError"></a>

### StateMigrationError

```python
class StateMigrationError(StateError)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/exceptions.py#L60)

Raised when a store's legacy-vs-TTL mode cannot be reconciled with what its
``default`` column family actually holds, or when the two TTL operational
levers contradict each other. Both situations need an operator decision --
the framework refuses to guess, because either guess can destroy data.

1. **TTL-stamped values on a legacy-flagged store** (the read path,
   ``RocksDBPartitionTransaction._get_bytes``). The partition opened with TTL
   bookkeeping on disk but WITHOUT the ``__ttl_enabled__`` flag and nothing
   flipped it -- either the open-time repair
   (``RocksDBStorePartition._repair_unflagged_stamped_store``) declined on an
   interrupted legacy-TTL migration, or the rollback lever reverted a v3.24.0
   adoption (``RocksDBStorePartition._rollback_provisional_adopt``), which
   deliberately leaves the adopted originals byte-identical and therefore
   still stamped. A ``default``-CF read then returned a value whose 8-byte
   prefix decodes as a plausible, still-live expiry stamp. Returning it raw
   hands the stamp to the value deserializer -- the crash loop this guard
   replaces, in which every restart dies with a
   ``StateSerializationError`` from the JSON decoder on ``8B||json``. Silently
   stripping eight bytes is worse: a genuine legacy value whose first eight
   bytes happen to decode would be corrupted with no way back. Operator
   action: set ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP=1`` and restart to flip
   the store into TTL mode (or, if ``QUIXSTREAMS_STATE_TTL_ROLLBACK=1`` is
   what suppressed the automatic repair, unset it), or rebuild the
   partition's state from its changelog.

2. **Contradictory operational levers**
   (``RocksDBStorePartition.__init__``).
   ``QUIXSTREAMS_STATE_TTL_ROLLBACK=1`` ("revert this store to legacy") and
   ``QUIXSTREAMS_STATE_TTL_FORCE_FLIP=1`` ("force this store into TTL
   mode") are mutually exclusive; set together they would fight each other
   on every open, so the partition refuses to open at all.

<a id="quixstreams.state.exceptions.ChangelogFlushError"></a>

### ChangelogFlushError

```python
class ChangelogFlushError(StateError)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/exceptions.py#L113)

Raised by the legacy-TTL backfill / recovery-completion paths when a chunk's
stamped changelog records could not be confirmed delivered within the bounded
flush timeout.

These paths MUST get each chunk durably onto the changelog before committing
the matching stamps to the local store; proceeding with undelivered records
would leave the local DB ahead of the changelog, so a peer rebuilding from the
changelog would diverge. Failing loudly here (rather than writing the local
batch) preserves that ordering invariant.

<a id="quixstreams.state.manager"></a>

## quixstreams.state.manager

<a id="quixstreams.state.manager.StateStoreManager"></a>

### StateStoreManager

```python
class StateStoreManager()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L35)

Class for managing state stores and partitions.

StateStoreManager is responsible for:
 - reacting to rebalance callbacks
 - managing the individual state stores
 - providing access to store transactions

<a id="quixstreams.state.manager.StateStoreManager.stores"></a>

#### StateStoreManager.stores

```python
@property
def stores() -> Dict[Optional[str], Dict[str, Store]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L93)

Map of registered state stores

**Returns**:

dict in format {stream_id: {store_name: store}}

<a id="quixstreams.state.manager.StateStoreManager.recovery_required"></a>

#### StateStoreManager.recovery\_required

```python
@property
def recovery_required() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L101)

Whether recovery needs to be done.

<a id="quixstreams.state.manager.StateStoreManager.using_changelogs"></a>

#### StateStoreManager.using\_changelogs

```python
@property
def using_changelogs() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L110)

Whether the StateStoreManager is using changelog topics

**Returns**:

using changelogs, as bool

<a id="quixstreams.state.manager.StateStoreManager.do_recovery"></a>

#### StateStoreManager.do\_recovery

```python
def do_recovery() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L122)

Perform a state recovery, if necessary.

<a id="quixstreams.state.manager.StateStoreManager.stop_recovery"></a>

#### StateStoreManager.stop\_recovery

```python
def stop_recovery() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L131)

Stop recovery (called during app shutdown).

<a id="quixstreams.state.manager.StateStoreManager.get_store"></a>

#### StateStoreManager.get\_store

```python
def get_store(stream_id: str,
              store_name: str = DEFAULT_STATE_STORE_NAME) -> Store
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L140)

Get a store for given name and stream id

**Arguments**:

- `stream_id`: stream id
- `store_name`: store name

**Returns**:

instance of `Store`

<a id="quixstreams.state.manager.StateStoreManager.register_store"></a>

#### StateStoreManager.register\_store

```python
def register_store(stream_id: Optional[str],
                   store_name: str = DEFAULT_STATE_STORE_NAME,
                   store_type: Optional[StoreTypes] = None,
                   changelog_config: Optional[TopicConfig] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L179)

Register a state store to be managed by StateStoreManager.

During processing, the StateStoreManager will react to rebalancing callbacks
and assign/revoke the partitions for registered stores.

**Arguments**:

- `stream_id`: stream id
- `store_name`: store name
- `store_type`: the storage type used for this store.
Default to StateStoreManager `default_store_type`
- `changelog_config`: changelog topic config.
Note: the compaction will be enabled for the changelog topic.

<a id="quixstreams.state.manager.StateStoreManager.register_windowed_store"></a>

#### StateStoreManager.register\_windowed\_store

```python
def register_windowed_store(
        stream_id: str,
        store_name: str,
        changelog_config: Optional[TopicConfig] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L269)

Register a windowed state store to be managed by StateStoreManager.

During processing, the StateStoreManager will react to rebalancing callbacks
and assign/revoke the partitions for registered stores.

Each window store can be registered only once for each stream_id.

**Arguments**:

- `stream_id`: stream id
- `store_name`: store name
- `changelog_config`: changelog topic config

<a id="quixstreams.state.manager.StateStoreManager.clear_stores"></a>

#### StateStoreManager.clear\_stores

```python
def clear_stores() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L309)

Delete all state stores managed by StateStoreManager.

<a id="quixstreams.state.manager.StateStoreManager.on_partition_assign"></a>

#### StateStoreManager.on\_partition\_assign

```python
def on_partition_assign(
        stream_id: Optional[str], partition: int,
        committed_offsets: dict[str, int]) -> Dict[str, StorePartition]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L326)

Assign store partitions for each registered store for the given stream_id

and partition number, and return a list of assigned `StorePartition` objects.

**Arguments**:

- `stream_id`: stream id
- `partition`: Kafka topic partition number
- `committed_offsets`: a dict with latest committed offsets
of all assigned topics for this partition number.

**Returns**:

list of assigned `StorePartition`

<a id="quixstreams.state.manager.StateStoreManager.resume_reassigned_data_partitions"></a>

#### StateStoreManager.resume\_reassigned\_data\_partitions

```python
def resume_reassigned_data_partitions(
        partitions: List[ConfluentPartition]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L355)

Resume data partitions still paused from a previous recovery generation.

Delegates to the RecoveryManager; no-op when state recovery is not enabled.
See `RecoveryManager.resume_reassigned_data_partitions`.

<a id="quixstreams.state.manager.StateStoreManager.pause_assigned_data_partitions"></a>

#### StateStoreManager.pause\_assigned\_data\_partitions

```python
def pause_assigned_data_partitions(
        partitions: List[ConfluentPartition]) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L367)

Pause the data partitions of a fresh assignment while recovery is running.

Delegates to the RecoveryManager; no-op when state recovery is not enabled
or no recovery loop is running.
See `RecoveryManager.pause_assigned_data_partitions`.

<a id="quixstreams.state.manager.StateStoreManager.on_partition_revoke"></a>

#### StateStoreManager.on\_partition\_revoke

```python
def on_partition_revoke(stream_id: str, partition: int) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L380)

Revoke store partitions for each registered store

for the given stream_id and partition number.

**Arguments**:

- `stream_id`: stream id
- `partition`: partition number

<a id="quixstreams.state.manager.StateStoreManager.destroy_partition_state"></a>

#### StateStoreManager.destroy\_partition\_state

```python
def destroy_partition_state(stream_id: str, partition: int) -> list[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L398)

Destroy persisted state for all stores of a stream partition.

**Arguments**:

- `stream_id`: stream id
- `partition`: partition number

**Returns**:

names of stores whose persisted state was destroyed.

<a id="quixstreams.state.manager.StateStoreManager.init"></a>

#### StateStoreManager.init

```python
def init() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L413)

Initialize `StateStoreManager` and create a store directory


<a id="quixstreams.state.manager.StateStoreManager.close"></a>

#### StateStoreManager.close

```python
def close() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/manager.py#L420)

Close all registered stores and flush the dedicated migration
producer, if one was ever used.

<a id="quixstreams.state.serialization"></a>

## quixstreams.state.serialization

<a id="quixstreams.state.serialization.encode_integer_pair"></a>

#### encode\_integer\_pair

```python
def encode_integer_pair(integer_1: int, integer_2: int) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/serialization.py#L56)

Encode a pair of integers into bytes of the following format:

```<integer_1>|<integer_2>```

Encoding integers this way make them sortable in RocksDB within the same prefix.

**Arguments**:

- `integer_1`: first integer
- `integer_2`: second integer

**Returns**:

integers as bytes

<a id="quixstreams.state.serialization.decode_integer_pair"></a>

#### decode\_integer\_pair

```python
def decode_integer_pair(value: bytes) -> tuple[int, int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/serialization.py#L70)

Decode a pair of integers from bytes of the following format:

```<integer_1>|<integer_2>```

**Arguments**:

- `value`: bytes

**Returns**:

tuple of integers

<a id="quixstreams.state.serialization.append_integer"></a>

#### append\_integer

```python
def append_integer(base_bytes: bytes, integer: int) -> bytes
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/serialization.py#L82)

Append integer to the base bytes

Format:
```<base_bytes>|<integer>```

**Arguments**:

- `base_bytes`: base bytes
- `integer`: integer to append

**Returns**:

bytes

<a id="quixstreams.state.base.store"></a>

## quixstreams.state.base.store

<a id="quixstreams.state.base.store.Store"></a>

### Store

```python
class Store(ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/store.py#L15)

Abstract state store.

It keeps track of individual store partitions and provides access to the
partitions' transactions.

<a id="quixstreams.state.base.store.Store.stream_id"></a>

#### Store.stream\_id

```python
@property
def stream_id() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/store.py#L39)

Topic name

<a id="quixstreams.state.base.store.Store.name"></a>

#### Store.name

```python
@property
def name() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/store.py#L46)

Store name

<a id="quixstreams.state.base.store.Store.partitions"></a>

#### Store.partitions

```python
@property
def partitions() -> Dict[int, StorePartition]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/store.py#L53)

Mapping of assigned store partitions

**Returns**:

dict of "{partition: <StorePartition>}"

<a id="quixstreams.state.base.store.Store.assign_partition"></a>

#### Store.assign\_partition

```python
def assign_partition(partition: int) -> StorePartition
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/store.py#L60)

Assign new store partition

**Arguments**:

- `partition`: partition number

**Returns**:

instance of `StorePartition`

<a id="quixstreams.state.base.store.Store.revoke_partition"></a>

#### Store.revoke\_partition

```python
def revoke_partition(partition: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/store.py#L87)

Revoke assigned store partition

**Arguments**:

- `partition`: partition number

<a id="quixstreams.state.base.store.Store.destroy_partition"></a>

#### Store.destroy\_partition

```python
def destroy_partition(partition: int) -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/store.py#L105)

Delete any persisted data for a store partition.

**Arguments**:

- `partition`: partition number

**Returns**:

True when persisted data was deleted, otherwise False.

<a id="quixstreams.state.base.store.Store.start_partition_transaction"></a>

#### Store.start\_partition\_transaction

```python
def start_partition_transaction(partition: int) -> PartitionTransaction
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/store.py#L114)

Start a new partition transaction.

`PartitionTransaction` is the primary interface for working with data in Stores.

**Arguments**:

- `partition`: partition number

**Returns**:

instance of `PartitionTransaction`

<a id="quixstreams.state.base.store.Store.close"></a>

#### Store.close

```python
def close()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/store.py#L132)

Close store and revoke all store partitions

<a id="quixstreams.state.base.partition"></a>

## quixstreams.state.base.partition

<a id="quixstreams.state.base.partition.StorePartition"></a>

### StorePartition

```python
class StorePartition(ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L21)

A base class to access state in the underlying storage.
It represents a single instance of some storage (e.g. a single database for
the persistent storage).

<a id="quixstreams.state.base.partition.StorePartition.get_changelog_offset"></a>

#### StorePartition.get\_changelog\_offset

```python
@abstractmethod
def get_changelog_offset() -> Optional[int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L43)

Get the changelog offset that the state is up-to-date with.

**Returns**:

offset or `None` if there's no processed offset yet

<a id="quixstreams.state.base.partition.StorePartition.write_changelog_offset"></a>

#### StorePartition.write\_changelog\_offset

```python
@abstractmethod
def write_changelog_offset(offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L51)

Write a new changelog offset to the db.

To be used when we simply need to update the changelog offset without touching
the actual data.

**Arguments**:

- `offset`: new changelog offset

<a id="quixstreams.state.base.partition.StorePartition.write"></a>

#### StorePartition.write

```python
@abstractmethod
def write(cache: PartitionTransactionCache, changelog_offset: Optional[int])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L62)

Update the state with data from the update cache

**Arguments**:

- `cache`: The modified data
- `changelog_offset`: The changelog message offset of the data.

<a id="quixstreams.state.base.partition.StorePartition.get"></a>

#### StorePartition.get

```python
@abstractmethod
def get(key: bytes,
        cf_name: str = "default") -> Union[bytes, Literal[Marker.UNDEFINED]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L75)

Get a key from the store

**Arguments**:

- `key`: a key encoded to `bytes`
- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

a value if the key is present in the store. Otherwise, `default`

<a id="quixstreams.state.base.partition.StorePartition.exists"></a>

#### StorePartition.exists

```python
@abstractmethod
def exists(key: bytes, cf_name: str = "default") -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L87)

Check if a key is present in the store.

**Arguments**:

- `key`: a key encoded to `bytes`.
- `cf_name`: rocksdb column family name. Default - "default"

**Returns**:

`True` if the key is present, `False` otherwise.

<a id="quixstreams.state.base.partition.StorePartition.recover_from_changelog_message"></a>

#### StorePartition.recover\_from\_changelog\_message

```python
@abstractmethod
def recover_from_changelog_message(key: bytes,
                                   value: Optional[bytes],
                                   cf_name: str,
                                   offset: int,
                                   ttl_stamped: bool = False)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L97)

Updates state from a given changelog message.

**Arguments**:

- `key`: changelog message key
- `value`: changelog message value
- `cf_name`: column family name
- `offset`: changelog message offset
- `ttl_stamped`: True when the changelog record carries the
``__ttl_stamped__`` header — i.e. the value is a stamped
default-CF record. Absent/False = legacy / un-stamped.

<a id="quixstreams.state.base.partition.StorePartition.complete_recovery"></a>

#### StorePartition.complete\_recovery

```python
def complete_recovery() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L117)

Recovery-finalize hook, called once by the recovery manager after this
partition has replayed every changelog message up to the high-watermark
and before it is handed to live processing.

The default is a no-op. The RocksDB and memory backends both override
this to complete an interrupted legacy-TTL migration whose changelog
replayed as MIXED (some ``__ttl_stamped__``-header records + some
header-absent legacy records) — see
``RocksDBStorePartition.complete_recovery`` and
``MemoryStorePartition.complete_recovery``.

<a id="quixstreams.state.base.partition.StorePartition.has_incomplete_ttl_migration"></a>

#### StorePartition.has\_incomplete\_ttl\_migration

```python
def has_incomplete_ttl_migration() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L132)

Whether this partition has a durably-recorded, not-yet-finished legacy-TTL
migration that must be completed via :meth:`complete_recovery`.

True iff the partition is persisted-flipped into TTL mode AND its
``__ttl_backfill_pending__`` census still holds leftover legacy keys AND
no durable "migration done" marker is present. The recovery layer consults
this so a restart whose changelog offset is already caught up
(``highwater-1 == offset``, so the normal "state behind" check is False)
still runs the completion pass instead of stranding the leftovers.

The default is ``False`` — only the RocksDB backend has the durable
pending census + flip flag on disk that this detects. The memory backend
re-recovers from the changelog on every open (full replay), so the
offset-caught-up crash window does not apply to it.

<a id="quixstreams.state.base.partition.StorePartition.begin"></a>

#### StorePartition.begin

```python
@abstractmethod
def begin() -> PartitionTransaction
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/partition.py#L152)

Start a new `PartitionTransaction`

Using `PartitionTransaction` is a recommended way for accessing the data.

<a id="quixstreams.state.base.transaction"></a>

## quixstreams.state.base.transaction

<a id="quixstreams.state.base.transaction.PartitionTransactionCache"></a>

### PartitionTransactionCache

```python
class PartitionTransactionCache()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L57)

A cache with the data updated in the current PartitionTransaction.
It is used to read-your-own-writes before the transaction is committed to the Store.

Internally, updates and deletes are separated into two separate structures
to simplify the querying over them.

<a id="quixstreams.state.base.transaction.PartitionTransactionCache.get"></a>

#### PartitionTransactionCache.get

```python
def get(key: bytes,
        prefix: bytes,
        cf_name: str = "default") -> Union[bytes, Marker]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L80)

Get a value for the key.

Returns the key value if it has been updated during the transaction.

If the key has already been deleted, returns "DELETED" sentinel
(we don't need to check the actual store).
If the key is not present in the cache, returns "UNDEFINED sentinel
(we need to check the store).

:param: key: key as bytes
:param: prefix: key prefix as bytes
:param: cf_name: column family name


<a id="quixstreams.state.base.transaction.PartitionTransactionCache.set"></a>

#### PartitionTransactionCache.set

```python
def set(key: bytes, value: bytes, prefix: bytes, cf_name: str = "default")
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L110)

Set a value for the key.

:param: key: key as bytes
:param: value: value as bytes
:param: prefix: key prefix as bytes
:param: cf_name: column family name


<a id="quixstreams.state.base.transaction.PartitionTransactionCache.delete"></a>

#### PartitionTransactionCache.delete

```python
def delete(key: Any, prefix: bytes, cf_name: str = "default")
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L123)

Delete a key.

:param: key: key as bytes
:param: prefix: key prefix as bytes
:param: cf_name: column family name


<a id="quixstreams.state.base.transaction.PartitionTransactionCache.get_column_families"></a>

#### PartitionTransactionCache.get\_column\_families

```python
def get_column_families() -> Set[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L138)

Get all update column families.

<a id="quixstreams.state.base.transaction.PartitionTransactionCache.get_updates"></a>

#### PartitionTransactionCache.get\_updates

```python
def get_updates(cf_name: str = "default") -> Dict[bytes, Dict[bytes, bytes]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L144)

Get all updated keys (excluding deleted)

in the format "{<prefix>: {<key>: <value>}}".

:param: cf_name: column family name


<a id="quixstreams.state.base.transaction.PartitionTransactionCache.get_deletes"></a>

#### PartitionTransactionCache.get\_deletes

```python
def get_deletes(cf_name: str = "default") -> Set[bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L153)

Get all deleted keys (excluding updated) as a set.

<a id="quixstreams.state.base.transaction.PartitionTransactionStatus"></a>

### PartitionTransactionStatus

```python
class PartitionTransactionStatus(enum.Enum)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L160)

<a id="quixstreams.state.base.transaction.PartitionTransactionStatus.STARTED"></a>

#### STARTED

Transaction is started and accepts updates

<a id="quixstreams.state.base.transaction.PartitionTransactionStatus.PREPARED"></a>

#### PREPARED

Transaction is prepared, it can no longer receive updates

<a id="quixstreams.state.base.transaction.PartitionTransactionStatus.COMPLETE"></a>

#### COMPLETE

Transaction is fully completed, it cannot be used anymore

<a id="quixstreams.state.base.transaction.PartitionTransactionStatus.FAILED"></a>

#### FAILED

Transaction is failed, it cannot be used anymore

<a id="quixstreams.state.base.transaction.validate_transaction_status"></a>

#### validate\_transaction\_status

```python
def validate_transaction_status(*allowed: PartitionTransactionStatus)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L171)

Check that the status of `RocksDBTransaction` is valid before calling a method

<a id="quixstreams.state.base.transaction.PartitionTransaction"></a>

### PartitionTransaction

```python
class PartitionTransaction(ABC, Generic[K, V])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L195)

A transaction class to perform simple key-value operations like
"get", "set", "delete" and "exists" on a single storage partition.

<a id="quixstreams.state.base.transaction.PartitionTransaction.failed"></a>

#### PartitionTransaction.failed

```python
@property
def failed() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L227)

Return `True` if transaction failed to update data at some point.

Failed transactions cannot be re-used.

**Returns**:

bool

<a id="quixstreams.state.base.transaction.PartitionTransaction.completed"></a>

#### PartitionTransaction.completed

```python
@property
def completed() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L237)

Return `True` if transaction is successfully completed.

Completed transactions cannot be re-used.

**Returns**:

bool

<a id="quixstreams.state.base.transaction.PartitionTransaction.prepared"></a>

#### PartitionTransaction.prepared

```python
@property
def prepared() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L247)

Return `True` if transaction is prepared completed.

Prepared transactions cannot receive new updates, but can be flushed.

**Returns**:

bool

<a id="quixstreams.state.base.transaction.PartitionTransaction.changelog_topic_partition"></a>

#### PartitionTransaction.changelog\_topic\_partition

```python
@property
def changelog_topic_partition() -> Optional[Tuple[str, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L261)

Return the changelog topic-partition for the StorePartition of this transaction.

Returns `None` if changelog_producer is not provided.

**Returns**:

(topic, partition) or None

<a id="quixstreams.state.base.transaction.PartitionTransaction.as_state"></a>

#### PartitionTransaction.as\_state

```python
def as_state(prefix: Any = DEFAULT_PREFIX,
             timestamp: Optional[int] = None) -> State[K, V]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L288)

Create an instance implementing the `State` protocol to be provided

to `StreamingDataFrame` functions.
All operations called on this State object will be prefixed with
the supplied `prefix`.

**Arguments**:

- `prefix`: a key prefix for the State proxy
- `timestamp`: the current record's event-time in milliseconds.
Required for stores with TTL enabled; ignored otherwise. The
framework injects this on every record via the stateful
wrapper in ``StreamingDataFrame`` so user code does not need
to pass it explicitly.

**Returns**:

an instance implementing the `State` protocol

<a id="quixstreams.state.base.transaction.PartitionTransaction.get"></a>

#### PartitionTransaction.get

```python
def get(key: K,
        prefix: bytes,
        default: Optional[V] = None,
        cf_name: str = "default",
        timestamp: Optional[int] = None) -> Optional[V]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L338)

Get a key from the store.

It returns `None` if the key is not found and `default` is not provided.

**Arguments**:

- `key`: key
- `prefix`: a key prefix
- `default`: default value to return if the key is not found
- `cf_name`: column family name
- `timestamp`: current record event-time, in milliseconds.
Used by TTL-aware transaction subclasses to advance the
partition high-water mark for read-time expiry filtering;
ignored by the base implementation.

**Returns**:

value or None if the key is not found and `default` is not provided

<a id="quixstreams.state.base.transaction.PartitionTransaction.get_bytes"></a>

#### PartitionTransaction.get\_bytes

```python
def get_bytes(key: K,
              prefix: bytes,
              default: Optional[bytes] = None,
              cf_name: str = "default",
              timestamp: Optional[int] = None) -> Optional[bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L388)

Get a key from the store.

It returns `None` if the key is not found and `default` is not provided.

**Arguments**:

- `key`: key
- `prefix`: a key prefix
- `default`: default value to return if the key is not found
- `cf_name`: column family name
- `timestamp`: current record event-time, in milliseconds.
Used by TTL-aware transaction subclasses; ignored by the base
implementation.

**Returns**:

value as bytes or None if the key is not found and `default` is not provided

<a id="quixstreams.state.base.transaction.PartitionTransaction.set"></a>

#### PartitionTransaction.set

```python
def set(key: K,
        value: V,
        prefix: bytes,
        cf_name: str = "default",
        timestamp: Optional[int] = None,
        ttl: Optional[timedelta] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L435)

Set value for the key.

**Arguments**:

- `key`: key
- `prefix`: a key prefix
- `value`: value
- `cf_name`: column family name
- `timestamp`: current record event-time, in milliseconds.
Used by TTL-aware transaction subclasses to stamp the value
with ``timestamp + ttl``; required when ``ttl`` is provided
on a TTL-aware store.
- `ttl`: optional per-write event-time TTL. See
:class:`quixstreams.state.base.State.set`.

<a id="quixstreams.state.base.transaction.PartitionTransaction.set_bytes"></a>

#### PartitionTransaction.set\_bytes

```python
def set_bytes(key: K,
              value: bytes,
              prefix: bytes,
              cf_name: str = "default",
              timestamp: Optional[int] = None,
              ttl: Optional[timedelta] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L473)

Set bytes value for the key.

**Arguments**:

- `key`: key
- `prefix`: a key prefix
- `value`: value
- `cf_name`: column family name
- `timestamp`: current record event-time, in milliseconds.
Used by TTL-aware transaction subclasses; ignored by the base
implementation.
- `ttl`: optional per-write event-time TTL. See
:class:`quixstreams.state.base.State.set_bytes`.

<a id="quixstreams.state.base.transaction.PartitionTransaction.delete"></a>

#### PartitionTransaction.delete

```python
@validate_transaction_status(PartitionTransactionStatus.STARTED)
def delete(key: K, prefix: bytes, cf_name: str = "default")
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L534)

Delete value for the key.

This function always returns `None`, even if value is not found.

**Arguments**:

- `key`: key
- `prefix`: a key prefix
- `cf_name`: column family name

<a id="quixstreams.state.base.transaction.PartitionTransaction.exists"></a>

#### PartitionTransaction.exists

```python
@validate_transaction_status(PartitionTransactionStatus.STARTED)
def exists(key: K,
           prefix: bytes,
           cf_name: str = "default",
           timestamp: Optional[int] = None) -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L553)

Check if the key exists in state.

**Arguments**:

- `key`: key
- `prefix`: a key prefix
- `cf_name`: column family name
- `timestamp`: current record event-time, in milliseconds.
Used by TTL-aware transaction subclasses; ignored by the base
implementation.

**Returns**:

True if key exists, False otherwise

<a id="quixstreams.state.base.transaction.PartitionTransaction.set_sweep_time_limit"></a>

#### PartitionTransaction.set\_sweep\_time\_limit

```python
def set_sweep_time_limit(seconds: float, force: bool = False) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L581)

Set the time that the store can use to remove expired entries during

the commit of this transaction.

The checkpoint calls it before `prepare()` and again before `flush()`,
each time with the share of its time budget for this store partition.
Stores that do not need a limit ignore it.

**Arguments**:

- `seconds`: the time limit in seconds
- `force`: when `True`, the limit also replaces a time limit from
the store's own options. The checkpoint sets it on a revoke.

<a id="quixstreams.state.base.transaction.PartitionTransaction.sweep_phase"></a>

#### PartitionTransaction.sweep\_phase

```python
@property
def sweep_phase() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L596)

The step of the commit in which this transaction removes expired
entries: `"prepare"`, `"flush"`, or `None` when it removes none.
The checkpoint divides its time budget between the transactions that
remove entries in the same step.

<a id="quixstreams.state.base.transaction.PartitionTransaction.prepare"></a>

#### PartitionTransaction.prepare

```python
@validate_transaction_status(PartitionTransactionStatus.STARTED)
def prepare(processed_offsets: Optional[dict[str, int]] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L606)

Produce changelog messages to the changelog topic for all changes accumulated

in this transaction and prepare transaction to flush its state to the state
store.

After successful `prepare()`, the transaction status is changed to PREPARED,
and it cannot receive updates anymore.

If changelog is disabled for this application, no updates will be produced
to the changelog topic.

**Arguments**:

- `processed_offsets`: the dict with <topic: offset> of the latest processed message

<a id="quixstreams.state.base.transaction.PartitionTransaction.flush"></a>

#### PartitionTransaction.flush

```python
@validate_transaction_status(PartitionTransactionStatus.STARTED,
                             PartitionTransactionStatus.PREPARED)
def flush(changelog_offset: Optional[int] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/transaction.py#L701)

Flush the recent updates to the database.

It writes the WriteBatch to RocksDB and marks itself as finished.

If writing fails, the transaction is marked as failed and
cannot be used anymore.

>***NOTE:*** If no keys have been modified during the transaction
    (i.e. no "set" or "delete" have been called at least once), it will
    not flush ANY data to the database including the offset to optimize
    I/O.

**Arguments**:

- `changelog_offset`: offset of the last produced changelog message,
optional.

<a id="quixstreams.state.base"></a>

## quixstreams.state.base

<a id="quixstreams.state.base.migration_flush"></a>

## quixstreams.state.base.migration\_flush

Shared migration delivery-confirm loop for the legacy-TTL migration produce
sites, used by both state backends:

- ``RocksDBStorePartition._flush_backfill_changelog`` — chunked on-disk path,
  progress-sliced loop (``max_slices=10``).
- ``MemoryStorePartition._confirm_migration_delivery_or_raise`` — single-shot
  in-RAM path (``max_slices=1``).

Both backends must enforce the same changelog-first invariant: a stamped
chunk / marker has to be **confirmed delivered on the changelog BEFORE the
local commit finalizes the migration locally**, or a crash would leave the
local store ahead of the changelog and a peer rebuild would diverge. The two
methods used to hand-mirror this logic, and the same accounting bugs had to be
fixed twice (the memory side was missed first time round) — hence one shared
implementation. The *decision* lives here; each caller maps the returned
verdict onto its own error message wording, which is legitimately local
(RocksDB embeds ``path=...``; memory embeds a caller-supplied context phrase).

The accounting the decision consumes is **per produce phase**, not per
partition: :class:`MigrationDeliveryPhase` (below) is constructed as a local by
each phase function, hands its own bound ``on_delivery`` to every record that
phase produces, and hands its own bound ``counters`` to this helper. A phase is
therefore judged exclusively on the records it produced itself.

The shared decision table, per flush slice:

1. ``None`` producer -> ``CONFIRMED`` without touching the producer.
2. ``flush(timeout=slice_timeout_s, migration=True)``; a non-``int`` return
   (an unconfigured test double / a producer with no delivery accounting) ->
   ``INDETERMINATE`` — do not block the local commit (the pre-existing "flush
   and proceed" behavior).
3. ``remaining == 0``: the SHARED producer's global send queue is fully
   drained, so every delivery callback has been served and THIS PHASE's
   records are each either acked or FAILED. A record that FAILED delivery is
   ALSO removed from the queue (its callback fired with ``err != None``, which
   never increments the acked counter) — so drained-but-unacked on a phase
   that produced through the counter-tracked route means a failed delivery,
   not a success (e.g. a sibling partition drained the global queue while this
   phase's own record failed). Waiting is pointless (a failed delivery
   never acks): ``DRAINED_UNACKED``. With ``produced == 0`` (counter-less
   direct-call test doubles), the pre-existing "0 backlog -> ``CONFIRMED``"
   is preserved unchanged.
4. ``remaining > 0``: prefer THIS PHASE's own ``produced - acked`` when it
   produced through the counter-tracked migration route — NOT ``flush()``'s
   int return, which is the GLOBAL in-flight count across every
   topic/partition on the shared migration producer; a sibling partition's
   wedged records would otherwise hold that count static and falsely abort a
   phase that has fully delivered its own records. Fall back to the int
   return only when this phase produced nothing through the
   counter-tracked route. ``outstanding <= 0`` -> ``CONFIRMED``.
5. A full slice with zero progress (``outstanding >= prev``) ->
   ``NO_PROGRESS`` — the timeout measures *lack of progress*, not total time,
   so a large-but-progressing chunk keeps going while a wedged broker
   surfaces after ~2 slices.
6. ``max_slices`` exhausted -> ``SLICES_EXHAUSTED`` (runaway cap), so an
   ever-shrinking trickle still terminates within the consumer's poll budget.

``counters`` is a zero-argument callable returning ``(produced, acked)`` and
is re-invoked on every slice, after each ``flush()``: the acked counter is
mutated by delivery callbacks that ``flush()`` itself serves, so passing plain
ints once would freeze the accounting mid-loop. In production it is always a
bound :meth:`MigrationDeliveryPhase.counters`.

**Structural invariant: ``acked <= produced``.** A phase's ``on_delivery`` is
only ever handed to that phase's own ``produce()`` calls, and each of those
calls is paired with exactly one ``record_produced()``, so no ack from any
other phase (or any other partition) can be counted here. The ``<= 0``
comparisons below are therefore retained as cheap *totality* over the int
domain, not as a guard against a reachable state: a negative ``outstanding``
returns ``CONFIRMED`` before ``prev`` is ever assigned, and ``DRAINED_UNACKED``
is gated on ``produced > acked``, so the arithmetic stays sound even if a
caller passes an arbitrary ``counters`` callable (test doubles do).

<a id="quixstreams.state.base.migration_flush.MigrationDeliveryPhase"></a>

### MigrationDeliveryPhase

```python
class MigrationDeliveryPhase()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/migration_flush.py#L91)

Delivery accounting for ONE legacy-TTL migration produce phase.

A "phase" is a single migration produce operation on one partition: a live
populated-legacy backfill (all of its chunks), a recovery-completion
re-stamp pass (all of its chunks), or one done-marker produce. Each phase
function constructs **its own** instance as a local, passes
:meth:`on_delivery` to every record it produces through the migration
route, calls :meth:`record_produced` once per such produce, and passes
:meth:`counters` to :func:`confirm_migration_delivery`. **One instance per
phase — never shared between phases and never reused.**

Why per phase and not per partition. A single shared ``(produced, acked)``
pair on the partition credits a *late* ack from phase N to whichever phase
is running when the callback is finally served — so a phase could be
falsely CONFIRMED by a sibling phase's ack (skipping the changelog-first
guarantee), or permanently wedged by a predecessor's unacked record (the
swallowed empty-census done marker used to pin corroboration, and with it
the TTL sweep, off for the life of the instance). Attributing the ack to
the **producing** phase removes both directions structurally, with no
counter reset to place and no per-site reachability argument to maintain.

**The dead-phase object is the landing pad, not a leak.** The producer's
callback queue keeps a finished phase's instance alive until it drops the
callback. That is intended: the late ack of a failed-or-slow record from a
finished phase must land *somewhere*, and landing on an otherwise
unreferenced two-int object is exactly how it is made harmless. Do NOT
"clean this up" by hoisting the instance onto the partition — that
reintroduces the shared-counter bug this class exists to remove.

<a id="quixstreams.state.base.migration_flush.MigrationDeliveryPhase.produced"></a>

#### MigrationDeliveryPhase.produced

```python
@property
def produced() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/migration_flush.py#L130)

Records this phase produced through the migration route.

<a id="quixstreams.state.base.migration_flush.MigrationDeliveryPhase.acked"></a>

#### MigrationDeliveryPhase.acked

```python
@property
def acked() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/migration_flush.py#L135)

Records of this phase whose delivery was confirmed successful.

<a id="quixstreams.state.base.migration_flush.MigrationDeliveryPhase.record_produced"></a>

#### MigrationDeliveryPhase.record\_produced

```python
def record_produced() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/migration_flush.py#L139)

Count one record produced through this phase's migration route. Call
once immediately after each ``changelog_producer.produce(...,
on_delivery=self.on_delivery)``.

<a id="quixstreams.state.base.migration_flush.MigrationDeliveryPhase.on_delivery"></a>

#### MigrationDeliveryPhase.on\_delivery

```python
def on_delivery(err: Optional[object], msg: Optional[object] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/migration_flush.py#L147)

``on_delivery``-compatible chained delivery callback for this phase's
migration produce calls. Counts a SUCCESSFUL delivery so
:func:`confirm_migration_delivery` can measure THIS PHASE's own
outstanding records rather than the shared producer's global queue
depth. Delivery errors are surfaced by the producer's own internal
callback (``InternalProducer._on_delivery`` latches them and
``flush()`` re-raises) and by the stall detector (a wedged record
simply never acks and trips the drained-but-unacked / no-progress
abort), so only successful acks are counted here.

<a id="quixstreams.state.base.migration_flush.MigrationDeliveryPhase.counters"></a>

#### MigrationDeliveryPhase.counters

```python
def counters() -> tuple[int, int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/migration_flush.py#L162)

``(produced, acked)`` snapshot for
:func:`confirm_migration_delivery`'s ``counters=`` argument. Passed as
a **bound method** so the helper re-reads live values per flush slice.

<a id="quixstreams.state.base.migration_flush.MigrationFlushVerdict"></a>

### MigrationFlushVerdict

```python
class MigrationFlushVerdict(Enum)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/migration_flush.py#L171)

Outcome classes of :func:`confirm_migration_delivery`.

<a id="quixstreams.state.base.migration_flush.MigrationFlushOutcome"></a>

### MigrationFlushOutcome

```python
@dataclass(frozen=True)
class MigrationFlushOutcome()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/migration_flush.py#L189)

Verdict plus the accounting the caller needs for its error message.

<a id="quixstreams.state.base.migration_flush.confirm_migration_delivery"></a>

#### confirm\_migration\_delivery

```python
def confirm_migration_delivery(
    changelog_producer: Optional["ChangelogProducer"],
    *,
    counters: Callable[[], tuple[int, int]],
    slice_timeout_s: float,
    max_slices: int,
    on_slice_progress: Optional[Callable[[int, int], None]] = None
) -> MigrationFlushOutcome
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/migration_flush.py#L207)

Run the bounded, progress-based migration flush loop and return a verdict.

See the module docstring for the full decision table and its rationale.
This function never converts a verdict into a raise — mapping a
non-CONFIRMED verdict onto

**Arguments**:

- `changelog_producer`: the partition's changelog producer, or ``None``
(no changelog configured -> ``CONFIRMED`` no-op).
- `counters`: zero-argument callable returning the produce phase's
``(produced, acked)`` migration-delivery counters — in production the
bound :meth:`MigrationDeliveryPhase.counters` of the phase whose
records are being confirmed. Re-invoked after every ``flush()`` slice —
the acked counter is mutated by the delivery callbacks that ``flush()``
serves.
- `slice_timeout_s`: per-slice flush timeout in seconds.
- `max_slices`: runaway cap on the number of flush slices (>= 1 on all
production paths; honoured verbatim, including ``max_slices == 1``).
- `on_slice_progress`: optional callback invoked once per *progressing*
slice with ``(outstanding, slice_no)`` (1-based slice number), for
per-slice debug logging.

<a id="quixstreams.state.base.state"></a>

## quixstreams.state.base.state

<a id="quixstreams.state.base.state.State"></a>

### State

```python
class State(ABC, Generic[K, V])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L18)

Primary interface for working with key-value state data from `StreamingDataFrame`

<a id="quixstreams.state.base.state.State.get"></a>

#### State.get

```python
@abstractmethod
def get(key: K, default: Optional[V] = None) -> Optional[V]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L30)

Get the value for key if key is present in the state, else default

**Arguments**:

- `key`: key
- `default`: default value to return if the key is not found

**Returns**:

value or None if the key is not found and `default` is not provided

<a id="quixstreams.state.base.state.State.get_bytes"></a>

#### State.get\_bytes

```python
def get_bytes(key: K, default: Optional[bytes] = None) -> Optional[bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L46)

Get the value for key if key is present in the state, else default

**Arguments**:

- `key`: key
- `default`: default value to return if the key is not found

**Returns**:

value as bytes or None if the key is not found and `default` is not provided

<a id="quixstreams.state.base.state.State.set"></a>

#### State.set

```python
@abstractmethod
def set(key: K, value: V, ttl: Optional[timedelta] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L56)

Set value for the key, optionally with a per-write expiry.

**Arguments**:

- `key`: key
- `value`: value
- `ttl`: optional event-time TTL. When set, the entry expires
``ttl`` after the current record's event-time and is filtered
from subsequent reads. ``None`` (default) writes a sentinel
stamp meaning "never expires", overwriting any prior TTL on
the same key.

<a id="quixstreams.state.base.state.State.set_bytes"></a>

#### State.set\_bytes

```python
@abstractmethod
def set_bytes(key: K, value: bytes, ttl: Optional[timedelta] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L71)

Set bytes value for the key, optionally with a per-write expiry.

**Arguments**:

- `key`: key
- `value`: value as bytes
- `ttl`: see :meth:`set`.

<a id="quixstreams.state.base.state.State.delete"></a>

#### State.delete

```python
@abstractmethod
def delete(key: K)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L82)

Delete value for the key.

This function always returns `None`, even if value is not found.

**Arguments**:

- `key`: key

<a id="quixstreams.state.base.state.State.exists"></a>

#### State.exists

```python
@abstractmethod
def exists(key: K) -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L92)

Check if the key exists in state.

**Arguments**:

- `key`: key

**Returns**:

True if key exists, False otherwise

<a id="quixstreams.state.base.state.TransactionState"></a>

### TransactionState

```python
class TransactionState(State)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L101)

<a id="quixstreams.state.base.state.TransactionState.__init__"></a>

#### TransactionState.\_\_init\_\_

```python
def __init__(prefix: bytes,
             transaction: "PartitionTransaction",
             timestamp: Optional[int] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L108)

Simple key-value state to be provided into `StreamingDataFrame` functions

**Arguments**:

- `transaction`: instance of `PartitionTransaction`
- `prefix`: serialized key prefix shared across calls
- `timestamp`: optional event-time of the current record (ms).
Used by TTL-aware partitions to stamp values on ``set()`` with
``record.timestamp + ttl`` and to filter expired entries on
``get()``. The framework injects this on every record via the
``StreamingDataFrame`` stateful wrapper.

<a id="quixstreams.state.base.state.TransactionState.get"></a>

#### TransactionState.get

```python
def get(key: K, default: Optional[V] = None) -> Optional[V]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L135)

Get the value for key if key is present in the state, else default

**Arguments**:

- `key`: key
- `default`: default value to return if the key is not found

**Returns**:

value or None if the key is not found and `default` is not provided

<a id="quixstreams.state.base.state.TransactionState.get_bytes"></a>

#### TransactionState.get\_bytes

```python
def get_bytes(key: K, default: Optional[bytes] = None) -> Optional[bytes]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L156)

Get the bytes value for key if key is present in the state, else default

**Arguments**:

- `key`: key
- `default`: default value to return if the key is not found

**Returns**:

value or None if the key is not found and `default` is not provided

<a id="quixstreams.state.base.state.TransactionState.set"></a>

#### TransactionState.set

```python
def set(key: K, value: V, ttl: Optional[timedelta] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L171)

Set value for the key, optionally with a per-write expiry.

**Arguments**:

- `key`: key
- `value`: value
- `ttl`: optional event-time TTL. See :class:`State.set`.

<a id="quixstreams.state.base.state.TransactionState.set_bytes"></a>

#### TransactionState.set\_bytes

```python
def set_bytes(key: K, value: bytes, ttl: Optional[timedelta] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L187)

Set bytes value for the key, optionally with a per-write expiry.

**Arguments**:

- `key`: key
- `value`: value as bytes
- `ttl`: optional event-time TTL. See :class:`State.set`.

<a id="quixstreams.state.base.state.TransactionState.delete"></a>

#### TransactionState.delete

```python
def delete(key: K)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L203)

Delete value for the key.

This function always returns `None`, even if value is not found.

**Arguments**:

- `key`: key

<a id="quixstreams.state.base.state.TransactionState.exists"></a>

#### TransactionState.exists

```python
def exists(key: K) -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/state/base/state.py#L212)

Check if the key exists in state.

**Arguments**:

- `key`: key

**Returns**:

True if key exists, False otherwise

<a id="quixstreams.exceptions"></a>

## quixstreams.exceptions

<a id="quixstreams.exceptions.assignment"></a>

## quixstreams.exceptions.assignment

<a id="quixstreams.exceptions.assignment.PartitionAssignmentError"></a>

### PartitionAssignmentError

```python
class PartitionAssignmentError(QuixException)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/exceptions/assignment.py#L6)

Error happened during partition rebalancing.
Raised from `on_assign`, `on_revoke` and `on_lost` callbacks

<a id="quixstreams.exceptions.base"></a>

## quixstreams.exceptions.base

<a id="quixstreams.context"></a>

## quixstreams.context

<a id="quixstreams.context.set_message_context"></a>

#### set\_message\_context

```python
def set_message_context(context: Optional[MessageContext])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/context.py#L22)

Set a MessageContext for the current message in the given `contextvars.Context`

>***NOTE:*** This is for advanced usage only. If you need to change the message key,
`StreamingDataFrame.to_topic()` has an argument for it.


Example Snippet:

```python
from quixstreams import Application, set_message_context, message_context

# Changes the current sdf value based on what the message partition is.
def alter_context(value):
    context = message_context()
    if value > 1:
        context.headers = context.headers + (b"cool_new_header", value.encode())
        set_message_context(context)

app = Application()
sdf = app.dataframe()
sdf = sdf.update(lambda value: alter_context(value))
```

**Arguments**:

- `context`: instance of `MessageContext`

<a id="quixstreams.context.message_context"></a>

#### message\_context

```python
def message_context() -> MessageContext
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/context.py#L53)

Get a MessageContext for the current message, which houses most of the message

metadata, like:
    - key
    - timestamp
    - partition
    - offset


Example Snippet:

```python
from quixstreams import Application, message_context

# Changes the current sdf value based on what the message partition is.

app = Application()
sdf = app.dataframe()
sdf = sdf.apply(lambda value: 1 if message_context().partition == 2 else 0)
```

**Returns**:

instance of `MessageContext`

<a id="quixstreams.kafka.configuration"></a>

## quixstreams.kafka.configuration

<a id="quixstreams.kafka.configuration.ConnectionConfig"></a>

### ConnectionConfig

```python
class ConnectionConfig(BaseSettings)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/configuration.py#L21)

Provides an interface for all librdkafka connection-based configs.

Allows converting to or from a librdkafka dictionary.

Also obscures secrets and handles any case sensitivity issues.

<a id="quixstreams.kafka.configuration.ConnectionConfig.settings_customise_sources"></a>

#### ConnectionConfig.settings\_customise\_sources

```python
@classmethod
def settings_customise_sources(
    cls, settings_cls: Type[PydanticBaseSettings],
    init_settings: PydanticBaseSettingsSource,
    env_settings: PydanticBaseSettingsSource,
    dotenv_settings: PydanticBaseSettingsSource,
    file_secret_settings: PydanticBaseSettingsSource
) -> Tuple[PydanticBaseSettingsSource, ...]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/configuration.py#L101)

Included to ignore reading/setting values from the environment

<a id="quixstreams.kafka.configuration.ConnectionConfig.from_librdkafka_dict"></a>

#### ConnectionConfig.from\_librdkafka\_dict

```python
@classmethod
def from_librdkafka_dict(cls,
                         config: dict,
                         ignore_extras: bool = False) -> "ConnectionConfig"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/configuration.py#L115)

Create a `ConnectionConfig` from a librdkafka config dictionary.

**Arguments**:

- `config`: a dict of configs (like {"bootstrap.servers": "url"})
- `ignore_extras`: Ignore non-connection settings (else raise exception)

**Returns**:

a ConnectionConfig

<a id="quixstreams.kafka.configuration.ConnectionConfig.as_librdkafka_dict"></a>

#### ConnectionConfig.as\_librdkafka\_dict

```python
def as_librdkafka_dict(plaintext_secrets: bool = True) -> dict
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/configuration.py#L132)

Dump any non-empty config values as a librdkafka dictionary.

>***NOTE***: All secret values will be dumped in PLAINTEXT by default.

**Arguments**:

- `plaintext_secrets`: whether secret values are plaintext or obscured (***)

**Returns**:

a librdkafka-compatible dictionary

<a id="quixstreams.kafka"></a>

## quixstreams.kafka

<a id="quixstreams.kafka.producer"></a>

## quixstreams.kafka.producer

<a id="quixstreams.kafka.producer.Producer"></a>

### Producer

```python
class Producer()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/producer.py#L68)

<a id="quixstreams.kafka.producer.Producer.__init__"></a>

#### Producer.\_\_init\_\_

```python
def __init__(broker_address: Union[str, ConnectionConfig],
             logger: logging.Logger = logger,
             error_callback: Callable[[KafkaError], None] = _default_error_cb,
             extra_config: Optional[dict] = None,
             flush_timeout: Optional[float] = None,
             transactional: bool = False)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/producer.py#L69)

A wrapper around `confluent_kafka.Producer`.

It initializes `confluent_kafka.Producer` on demand
avoiding network calls during `__init__`, provides typing info for methods
and some reasonable defaults.

**Arguments**:

- `broker_address`: Connection settings for Kafka.
Accepts string with Kafka broker host and port formatted as `<host>:<port>`,
or a ConnectionConfig object if authentication is required.
- `logger`: a Logger instance to attach librdkafka logging to
- `error_callback`: callback used for producer errors
- `extra_config`: A dictionary with additional options that
will be passed to `confluent_kafka.Producer` as is.
Note: values passed as arguments override values in `extra_config`.
- `flush_timeout`: The time the producer is waiting for all messages to be delivered.
- `transactional`: if `True`, the Producer will go into the transactional
mode where you can use the Kafka Transactions API.
By default, the "transactional.id" is generated randomly on init.
To customize it, pass it via the `extra_config` parameter.

<a id="quixstreams.kafka.producer.Producer.produce"></a>

#### Producer.produce

```python
def produce(topic: str,
            value: Optional[Union[str, bytes]] = None,
            key: Optional[Union[str, bytes]] = None,
            headers: Optional[Headers] = None,
            partition: Optional[int] = None,
            timestamp: Optional[int] = None,
            poll_timeout: float = PRODUCER_POLL_TIMEOUT,
            buffer_error_max_tries: int = PRODUCER_ON_ERROR_RETRIES,
            on_delivery: Optional[DeliveryCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/producer.py#L151)

Produce a message to a topic.

It also polls Kafka for callbacks before producing to minimize
the probability of `BufferError`.
If `BufferError` still happens, the method will poll Kafka with timeout
to free up the buffer and try again.

**Arguments**:

- `topic`: topic name
- `value`: message value
- `key`: message key
- `headers`: message headers
- `partition`: topic partition
- `timestamp`: message timestamp
- `poll_timeout`: timeout for `poll()` call in case of `BufferError`
- `buffer_error_max_tries`: max retries for `BufferError`.
Pass `0` to not retry after `BufferError`.
- `on_delivery`: the delivery callback to be triggered on `poll()`
for the produced message.

<a id="quixstreams.kafka.producer.Producer.poll"></a>

#### Producer.poll

```python
def poll(timeout: float = 0)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/producer.py#L212)

Polls the producer for events and calls `on_delivery` callbacks.

**Arguments**:

- `timeout`: poll timeout seconds; Default: 0 (unlike others)
> NOTE: -1 will hang indefinitely if there are no messages to acknowledge

<a id="quixstreams.kafka.producer.Producer.instantiated"></a>

#### Producer.instantiated

```python
@property
def instantiated() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/producer.py#L225)

Whether the underlying confluent producer has been created.

It is created lazily on first use, so this stays ``False`` for a
producer that never produced — callers can use it to skip teardown
work (e.g. a shutdown ``flush()``) without spinning up a librdkafka
handle just to flush nothing.

<a id="quixstreams.kafka.producer.Producer.flush"></a>

#### Producer.flush

```python
def flush(timeout: Optional[float] = None) -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/producer.py#L259)

Wait for all messages in the Producer queue to be delivered.

**Arguments**:

- `timeout` (`float`): time to attempt flushing (seconds).
None use producer default or -1 is infinite. Default: None

**Returns**:

number of messages remaining to flush

<a id="quixstreams.kafka.producer.Producer.purge"></a>

#### Producer.purge

```python
def purge()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/producer.py#L272)

Purge messages currently handled by the producer instance.

Drops the queued messages; voids the in-flight (produced but
unacknowledged) acks locally so their delivery becomes unknowable. Both
fire delivery reports carrying ``_PURGE_QUEUE`` / ``_PURGE_INFLIGHT``
errors. See ``InternalProducer.purge`` for the revoke-path policy and
why swallowing those errors is safe.

<a id="quixstreams.kafka.producer.Producer.raise_if_broker_unavailable"></a>

#### Producer.raise\_if\_broker\_unavailable

```python
def raise_if_broker_unavailable(timeout: float)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/producer.py#L359)

Raise if all brokers have been unavailable for longer than ``timeout`` seconds.

Periodically performs an active metadata probe to detect recovery
even when no messages are flowing (idle applications).

**Arguments**:

- `timeout`: seconds of continuous unavailability before raising.

**Raises**:

- `KafkaBrokerUnavailableError`: if the timeout has been exceeded.

<a id="quixstreams.kafka.consumer"></a>

## quixstreams.kafka.consumer

<a id="quixstreams.kafka.consumer.BaseConsumer"></a>

### BaseConsumer

```python
class BaseConsumer()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L93)

<a id="quixstreams.kafka.consumer.BaseConsumer.__init__"></a>

#### BaseConsumer.\_\_init\_\_

```python
def __init__(broker_address: Union[str, ConnectionConfig],
             consumer_group: Optional[str],
             auto_offset_reset: AutoOffsetReset,
             auto_commit_enable: bool = True,
             logger: logging.Logger = logger,
             error_callback: Callable[[KafkaError], None] = _default_error_cb,
             on_commit: Optional[Callable[
                 [Optional[KafkaError], List[TopicPartition]], None]] = None,
             extra_config: Optional[dict] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L94)

A wrapper around `confluent_kafka.Consumer`.

It initializes `confluent_kafka.Consumer` on demand
avoiding network calls during `__init__`, provides typing info for methods
and some reasonable defaults.

**Arguments**:

- `broker_address`: Connection settings for Kafka.
Accepts string with Kafka broker host and port formatted as `<host>:<port>`,
or a ConnectionConfig object if authentication is required.
- `consumer_group`: Kafka consumer group.
Passed as `group.id` to `confluent_kafka.Consumer`
- `auto_offset_reset`: Consumer `auto.offset.reset` setting.
Available values:
<br>"earliest" - automatically reset the offset to the smallest offset
<br>"latest" - automatically reset the offset to the largest offset
<br>"error" - trigger an error (`ERR__AUTO_OFFSET_RESET`) which is
    retrieved by consuming messages (used for testing)
- `auto_commit_enable`: If true, periodically commit offset of
the last message handed to the application. Default - `True`.
- `logger`: a Logger instance to attach librdkafka logging to
- `error_callback`: callback used for consumer errors
- `on_commit`: Offset commit result propagation callback.
Passed as "offset_commit_cb" to `confluent_kafka.Consumer`.
- `extra_config`: A dictionary with additional options that
will be passed to `confluent_kafka.Consumer` as is.
Note: values passed as arguments override values in `extra_config`.

<a id="quixstreams.kafka.consumer.BaseConsumer.raise_if_broker_unavailable"></a>

#### BaseConsumer.raise\_if\_broker\_unavailable

```python
def raise_if_broker_unavailable(timeout: float)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L248)

Raise if all brokers have been unavailable for longer than ``timeout`` seconds.

Periodically performs an active metadata probe to detect recovery
even when no messages are flowing (idle applications).

**Arguments**:

- `timeout`: seconds of continuous unavailability before raising.

**Raises**:

- `KafkaBrokerUnavailableError`: if the timeout has been exceeded.

<a id="quixstreams.kafka.consumer.BaseConsumer.poll"></a>

#### BaseConsumer.poll

```python
def poll(
    timeout: Optional[float] = None
) -> Optional[RawConfluentKafkaMessageProto]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L289)

Consumes a single message, calls callbacks and returns events.

The application must check the returned :py:class:`Message`
object's :py:func:`Message.error()` method to distinguish between proper
messages (error() returns None), or an event or error.

Note: a `RebalancingCallback` may be called from this method (
`on_assign`, `on_revoke`, or `on_lost`).

**Arguments**:

- `timeout` (`float`): Maximum time in seconds to block waiting for message,
event or callback. None or -1 is infinite. Default: None.

**Raises**:

- `RuntimeError`: if called on a closed consumer

**Returns**:

`Optional[Message]`: A `Message` object or `None` on timeout

<a id="quixstreams.kafka.consumer.BaseConsumer.unsubscribe"></a>

#### BaseConsumer.unsubscribe

```python
def unsubscribe()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L403)

Remove current subscription.

**Raises**:

- `KafkaException`: if a Kafka-based error occurs
- `RuntimeError`: if called on a closed consumer

<a id="quixstreams.kafka.consumer.BaseConsumer.store_offsets"></a>

#### BaseConsumer.store\_offsets

```python
def store_offsets(message: Optional[Message] = None,
                  offsets: Optional[List[TopicPartition]] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L412)

Store offsets for a message or a list of offsets.

`message` and `offsets` are mutually exclusive. The stored offsets
will be committed according to 'auto.commit.interval.ms' or manual
offset-less `commit`.
Note that 'enable.auto.offset.store' must be set to False when using this API.

**Arguments**:

- `message` (`confluent_kafka.Message`): Store message's offset+1.
- `offsets` (`List[TopicPartition]`): List of topic+partitions+offsets to store.

**Raises**:

- `KafkaException`: if a Kafka-based error occurs
- `RuntimeError`: if called on a closed consumer

<a id="quixstreams.kafka.consumer.BaseConsumer.commit"></a>

#### BaseConsumer.commit

```python
def commit(message: Optional[Message] = None,
           offsets: Optional[List[TopicPartition]] = None,
           asynchronous: bool = True) -> Optional[List[TopicPartition]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L443)

Commit a message or a list of offsets.

The `message` and `offsets` parameters are mutually exclusive.
If neither is set, the current partition assignment's offsets are used instead.
Use this method to commit offsets if you have 'enable.auto.commit' set to False.

**Arguments**:

- `message` (`Message`): Commit the message's offset+1.
Note: By convention, committed offsets reflect the next message
to be consumed, **not** the last message consumed.
- `offsets` (`List[TopicPartition]`): List of topic+partitions+offsets to commit.
- `asynchronous` (`bool`): If true, asynchronously commit, returning None
immediately. If False, the commit() call will block until the commit
succeeds or fails and the committed offsets will be returned (on success).
Note that specific partitions may have failed and the .err field of
each partition should be checked for success.

**Raises**:

- `KafkaException`: if a Kafka-based error occurs
- `RuntimeError`: if called on a closed consumer

<a id="quixstreams.kafka.consumer.BaseConsumer.committed"></a>

#### BaseConsumer.committed

```python
def committed(partitions: List[TopicPartition],
              timeout: Optional[float] = None) -> List[TopicPartition]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L484)

Retrieve committed offsets for the specified partitions.

**Arguments**:

- `partitions` (`List[TopicPartition]`): List of topic+partitions to query for stored offsets.
- `timeout` (`float`): Request timeout (seconds).
None or -1 is infinite. Default: None

**Raises**:

- `KafkaException`: if a Kafka-based error occurs
- `RuntimeError`: if called on a closed consumer

**Returns**:

`List[TopicPartition]`: List of topic+partitions with offset and possibly error set.

<a id="quixstreams.kafka.consumer.BaseConsumer.get_watermark_offsets"></a>

#### BaseConsumer.get\_watermark\_offsets

```python
def get_watermark_offsets(partition: TopicPartition,
                          timeout: Optional[float] = None,
                          cached: bool = False) -> Tuple[int, int]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L502)

Retrieve low and high offsets for the specified partition.

**Arguments**:

- `partition` (`TopicPartition`): Topic+partition to return offsets for.
- `timeout` (`float`): Request timeout (seconds). None or -1 is infinite.
Ignored if cached=True. Default: None
- `cached` (`bool`): Instead of querying the broker, use cached information.
Cached values: The low offset is updated periodically
(if statistics.interval.ms is set) while the high offset is updated on each
message fetched from the broker for this partition.

**Raises**:

- `KafkaException`: if a Kafka-based error occurs
- `RuntimeError`: if called on a closed consumer

**Returns**:

`Tuple[int, int]`: Tuple of (low,high) on success or None on timeout.
The high offset is the offset of the last message + 1.

<a id="quixstreams.kafka.consumer.BaseConsumer.list_topics"></a>

#### BaseConsumer.list\_topics

```python
def list_topics(topic: Optional[str] = None,
                timeout: Optional[float] = None) -> ClusterMetadata
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L528)

Request metadata from the cluster.

This method provides the same information as
listTopics(), describeTopics() and describeCluster() in  the Java Admin client.

**Arguments**:

- `topic` (`str`): If specified, only request information about this topic,
else return results for all topics in cluster.
Warning: If auto.create.topics.enable is set to true on the broker and
an unknown topic is specified, it will be created.
- `timeout` (`float`): The maximum response time before timing out
None or -1 is infinite. Default: None

**Raises**:

- `KafkaException`: if a Kafka-based error occurs

<a id="quixstreams.kafka.consumer.BaseConsumer.memberid"></a>

#### BaseConsumer.memberid

```python
def memberid() -> Optional[str]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L549)

Return this client's broker-assigned group member id.

The member id is assigned by the group coordinator and is propagated to
the consumer during rebalance.

**Raises**:

- `RuntimeError`: if called on a closed consumer

**Returns**:

`Optional[string]`: Member id string or None

<a id="quixstreams.kafka.consumer.BaseConsumer.offsets_for_times"></a>

#### BaseConsumer.offsets\_for\_times

```python
def offsets_for_times(partitions: List[TopicPartition],
                      timeout: Optional[float] = None) -> List[TopicPartition]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L562)

Look up offsets by timestamp for the specified partitions.

The returned offset for each partition is the earliest offset whose
timestamp is greater than or equal to the given timestamp in the
corresponding partition. If the provided timestamp exceeds that of the
last message in the partition, a value of -1 will be returned.

**Arguments**:

- `partitions` (`List[TopicPartition]`): topic+partitions with timestamps
in the TopicPartition.offset field.
- `timeout` (`float`): The maximum response time before timing out.
None or -1 is infinite. Default: None

**Raises**:

- `KafkaException`: if a Kafka-based error occurs
- `RuntimeError`: if called on a closed consumer

**Returns**:

`List[TopicPartition]`: List of topic+partition with offset field set and possibly error set

<a id="quixstreams.kafka.consumer.BaseConsumer.pause"></a>

#### BaseConsumer.pause

```python
def pause(partitions: List[TopicPartition])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L588)

Pause consumption for the provided list of partitions.

Paused partitions must be tracked manually.

Does NOT affect the result of `Consumer.assignment()`.

**Arguments**:

- `partitions` (`List[TopicPartition]`): List of topic+partitions to pause.

**Raises**:

- `KafkaException`: if a Kafka-based error occurs

<a id="quixstreams.kafka.consumer.BaseConsumer.resume"></a>

#### BaseConsumer.resume

```python
def resume(partitions: List[TopicPartition])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L601)

Resume consumption for the provided list of partitions.

**Arguments**:

- `partitions` (`List[TopicPartition]`): List of topic+partitions to resume.

**Raises**:

- `KafkaException`: if a Kafka-based error occurs

<a id="quixstreams.kafka.consumer.BaseConsumer.position"></a>

#### BaseConsumer.position

```python
def position(partitions: List[TopicPartition]) -> List[TopicPartition]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L611)

Retrieve current positions (offsets) for the specified partitions.

**Arguments**:

- `partitions` (`List[TopicPartition]`): List of topic+partitions to return
current offsets for. The current offset is the offset of
the last consumed message + 1.

**Raises**:

- `KafkaException`: if a Kafka-based error occurs
- `RuntimeError`: if called on a closed consumer

**Returns**:

`List[TopicPartition]`: List of topic+partitions with offset and possibly error set.

<a id="quixstreams.kafka.consumer.BaseConsumer.seek"></a>

#### BaseConsumer.seek

```python
def seek(partition: TopicPartition)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L625)

Set consume position for partition to offset.

The offset may be an absolute (>=0) or a
logical offset like `OFFSET_BEGINNING`.

`seek()` may only be used to update the consume offset of an
actively consumed partition (i.e., after `Consumer.assign()`),
to set the starting offset of partition not being consumed instead
pass the offset in an `assign()` call.

**Arguments**:

- `partition` (`TopicPartition`): Topic+partition+offset to seek to.

**Raises**:

- `KafkaException`: if a Kafka-based error occurs

<a id="quixstreams.kafka.consumer.BaseConsumer.assignment"></a>

#### BaseConsumer.assignment

```python
def assignment() -> List[TopicPartition]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L642)

Returns the current partition assignment.

**Raises**:

- `KafkaException`: if a Kafka-based error occurs
- `RuntimeError`: if called on a closed consumer

**Returns**:

`List[TopicPartition]`: List of assigned topic+partitions.

<a id="quixstreams.kafka.consumer.BaseConsumer.set_sasl_credentials"></a>

#### BaseConsumer.set\_sasl\_credentials

```python
def set_sasl_credentials(username: str, password: str)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L655)

Sets the SASL credentials used for this client.

These credentials will overwrite the old ones, and will be used the next
time the client needs to authenticate.
This method will not disconnect existing broker connections that have been
established with the old credentials.
This method is applicable only to SASL PLAIN and SCRAM mechanisms.

**Arguments**:

- `username` (`str`): your username
- `password` (`str`): your password

<a id="quixstreams.kafka.consumer.BaseConsumer.incremental_assign"></a>

#### BaseConsumer.incremental\_assign

```python
def incremental_assign(partitions: List[TopicPartition])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L669)

Assign new partitions.

Can be called outside the `Consumer` `on_assign` callback (multiple times).
Partitions immediately show on `Consumer.assignment()`.

Any additional partitions besides the ones passed during the `Consumer`
`on_assign` callback will NOT be associated with the consumer group.

**Arguments**:

- `partitions` (`List[TopicPartition]`): a list of topic partitions

<a id="quixstreams.kafka.consumer.BaseConsumer.assign"></a>

#### BaseConsumer.assign

```python
def assign(partitions: List[TopicPartition])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L683)

Set the consumer partition assignment to the provided list of `TopicPartition` and start consuming.

**Arguments**:

- `partitions` (`List[TopicPartition]`): List of topic+partitions and optionally initial offsets to start consuming from.

**Raises**:

- `None`: KafkaException
- `None`: RuntimeError if called on a closed consumer

<a id="quixstreams.kafka.consumer.BaseConsumer.incremental_unassign"></a>

#### BaseConsumer.incremental\_unassign

```python
def incremental_unassign(partitions: List[TopicPartition])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L693)

Revoke partitions.

Can be called outside an on_revoke callback.

**Arguments**:

- `partitions` (`List[TopicPartition]`): a list of topic partitions

<a id="quixstreams.kafka.consumer.BaseConsumer.unassign"></a>

#### BaseConsumer.unassign

```python
def unassign()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L703)

Removes the current partition assignment and stops consuming.

**Raises**:

- `KafkaException`: 
- `RuntimeError`: if called on a closed consumer

<a id="quixstreams.kafka.consumer.BaseConsumer.close"></a>

#### BaseConsumer.close

```python
def close()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L712)

Close down and terminate the Kafka Consumer.

Actions performed:

- Stops consuming.
- Commits offsets, unless the consumer property 'enable.auto.commit' is set to False.
- Leaves the consumer group.

Registered callbacks may be called from this method,
see `poll()` for more info.

<a id="quixstreams.kafka.consumer.BaseConsumer.consumer_group_metadata"></a>

#### BaseConsumer.consumer\_group\_metadata

```python
def consumer_group_metadata() -> GroupMetadata
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L729)

Used by the producer during consumer offset sending for an EOS transaction.

<a id="quixstreams.kafka.consumer.BaseConsumer.consume"></a>

#### BaseConsumer.consume

```python
def consume(
        num_messages: int = 1,
        timeout: Optional[float] = None
) -> list[RawConfluentKafkaMessageProto]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/consumer.py#L735)

Consumes a list of messages (possibly empty on timeout).

Callbacks may be executed as a side effect of calling this method.

**Arguments**:

- `num_messages`: The maximum number of messages to return.
Default: `1`.
- `timeout`: The maximum time in seconds to block waiting for message, event or callback.
Default: `None` (infinite).

<a id="quixstreams.kafka.exceptions"></a>

## quixstreams.kafka.exceptions

<a id="quixstreams.kafka.exceptions.KafkaProducerFencedError"></a>

### KafkaProducerFencedError

```python
class KafkaProducerFencedError(KafkaException)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/kafka/exceptions.py#L41)

Raised when the transactional producer is fenced by the broker.

It is a ``confluent_kafka.KafkaException`` and ``args[0]`` is the original
``KafkaError``, so code that handles ``KafkaException`` works unchanged.

<a id="quixstreams.app"></a>

## quixstreams.app

<a id="quixstreams.app.Application"></a>

### Application

```python
class Application()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L103)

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

<a id="quixstreams.app.Application.__init__"></a>

#### Application.\_\_init\_\_

```python
def __init__(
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
        use_changelog_topics: bool = True,
        auto_recover_from_source_offset_out_of_range: bool = True,
        state_recovery_offset_reset: StateRecoveryOffsetReset = "earliest",
        quix_config_builder: Optional[QuixKafkaConfigsBuilder] = None,
        topic_manager: Optional[TopicManager] = None,
        request_timeout: float = 30,
        topic_create_timeout: float = 60,
        processing_guarantee: ProcessingGuarantee = "at-least-once",
        max_partition_buffer_size: int = 10000,
        broker_availability_timeout: float = 120.0)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L141)

**Arguments**:

- `broker_address`: Connection settings for Kafka.
Used by Producer, Consumer, and Admin clients.
Accepts string with Kafka broker host and port formatted as `<host>:<port>`,
or a ConnectionConfig object if authentication is required.
Either this OR `quix_sdk_token` must be set to use `Application` (not both).
Takes priority over quix auto-configuration.
Linked Environment Variable: `Quix__Broker__Address`.
Default: `None`
- `quix_sdk_token`: If using the Quix Cloud, the SDK token to connect with.
Either this OR `broker_address` must be set to use Application (not both).
Linked Environment Variable: `Quix__Sdk__Token`.
Default: None (if not run on Quix Cloud)
  >***NOTE:*** the environment variable is set for you in the Quix Cloud
- `quix_portal_api`: If using the Quix Cloud, the cluster API URL to use.
Use it to connect to the dedicated Quix Cloud environment.
Linked Environment Variable: `Quix__Portal__Api`.
  >***NOTE:*** the environment variable is set for you in the Quix Cloud
- `consumer_group`: Kafka consumer group.
Passed as `group.id` to `confluent_kafka.Consumer`.
Linked Environment Variable: `Quix__Consumer_Group`.
Default - "quixstreams-default" (set during init)
  >***NOTE:*** Quix Applications will prefix it with the Quix workspace id.
- `commit_interval`: How often to commit the processed messages in seconds.
Default - 5.0.
- `commit_every`: Commit the checkpoint after processing N messages.
Use this parameter for more granular control of the commit schedule.
If the value is > 0, the application will commit the checkpoint after
processing the specified number of messages across all the assigned
partitions.
If the value is <= 0, only the `commit_interval` will be considered.
Default - 0.
    >***NOTE:*** Only input offsets are counted, and the application
    > may produce more results than the number of incoming messages.
- `auto_offset_reset`: Consumer `auto.offset.reset` setting
- `consumer_extra_config`: A dictionary with additional options that
will be passed to `confluent_kafka.Consumer` as is.
- `producer_extra_config`: A dictionary with additional options that
will be passed to `confluent_kafka.Producer` as is.
- `state_dir`: path to the application state directory.
Linked Environment Variable: `Quix__State__Dir`.
Default - `"state"`.
- `rocksdb_options`: RocksDB options.
If `None`, the default options will be used.
- `consumer_poll_timeout`: timeout for `InternalConsumer.poll()`. Default - `1.0`s
- `producer_poll_timeout`: timeout for `InternalProducer.poll()`. Default - `0`s.
- `on_message_processed`: a callback triggered when message is successfully
processed.
- `loglevel`: a log level for "quixstreams" logger.
Should be a string or None.
If `None` is passed, no logging will be configured.
You may pass `None` and configure "quixstreams" logger
externally using `logging` library.
Default - `"INFO"`.
- `auto_create_topics`: Create all `Topic`s made via Application.topic()
Default - `True`
- `use_changelog_topics`: Use changelog topics to back stateful operations
Default - `True`
- `auto_recover_from_source_offset_out_of_range`: If `True`, stateful
applications will delete local state for an assigned partition when the
committed source offset is older than the broker's retained offsets. The
source offset used after recovery is controlled by
`state_recovery_offset_reset`. If `False`, the application raises
`StateRecoveryOffsetOutOfRange` instead. Default - `True`.
- `state_recovery_offset_reset`: Source offset reset policy to use after
automatic state recovery deletes local state because the committed source
offset is no longer retained by Kafka. Use `"earliest"` to use the broker
low watermark as the changelog recovery boundary and resume source
consumption from there. Use `"latest"` to resume source consumption from
the broker high watermark and skip changelog records that carry processed
source-offset metadata; older changelog records without this metadata may
still be applied. Use `"match"` to follow `auto_offset_reset` (`"error"`
raises `StateRecoveryOffsetOutOfRange`). Default - `"earliest"`.
- `topic_manager`: A `TopicManager` instance
- `request_timeout`: timeout (seconds) for REST-based requests
- `topic_create_timeout`: timeout (seconds) for topic create finalization
- `processing_guarantee`: Use "exactly-once" or "at-least-once" processing.
- `max_partition_buffer_size`: the maximum number of messages to buffer per topic partition to consider it full.
The buffering is used to consume messages in-order between multiple partitions with the same number.
It is a soft limit, and the actual number of buffered messages can be up to x2 higher.
Lower value decreases the memory use, but increases the latency.
Default - `10000`.
- `broker_availability_timeout`: timeout in seconds. If all Kafka brokers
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
- `on_consumer_error`: triggered when internal `InternalConsumer` fails
to poll Kafka or cannot deserialize a message.
- `on_processing_error`: triggered when exception is raised within
`StreamingDataFrame.process()`.
- `on_producer_error`: triggered when `InternalProducer` fails to serialize
or to produce a message to Kafka, or when Kafka reports a delivery error
    for a message produced from a `StreamingDataFrame` (the callback
    receives the `Row` of the failed message).
    Delivery errors for changelog and repartition topics are never
    passed to the callback. While a `Row` is being processed they are
    still raised through `on_processing_error`, which may suppress
    them.
<br><br>***Quix Cloud Parameters***<br>
- `quix_config_builder`: instance of `QuixKafkaConfigsBuilder` to be used
instead of the default one.
> NOTE: It is recommended to just use `quix_sdk_token` instead.

<a id="quixstreams.app.Application.Quix"></a>

#### Application.Quix

```python
@classmethod
def Quix(cls, *args, **kwargs)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L481)

RAISES EXCEPTION: DEPRECATED.

use Application() with "quix_sdk_token" parameter or set the "Quix__Sdk__Token"
environment variable.

<a id="quixstreams.app.Application.topic"></a>

#### Application.topic

```python
def topic(name: str,
          value_deserializer: DeserializerType = "json",
          key_deserializer: DeserializerType = "bytes",
          value_serializer: SerializerType = "json",
          key_serializer: SerializerType = "bytes",
          config: Optional[TopicConfig] = None,
          timestamp_extractor: Optional[TimestampExtractor] = None) -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L513)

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

**Arguments**:

- `name`: topic name
>***NOTE:*** If the application is created via `Quix.Application()`,
the topic name will be prefixed by Quix workspace id, and it will
be `<workspace_id>-<name>`
- `value_deserializer`: a deserializer type for values; default="json"
- `key_deserializer`: a deserializer type for keys; default="bytes"
- `value_serializer`: a serializer type for values; default="json"
- `key_serializer`: a serializer type for keys; default="bytes"
- `config`: optional topic configurations (for creation/validation)
>***NOTE:*** will not create without Application's auto_create_topics set
to True (is True by default)
- `timestamp_extractor`: a callable that returns a timestamp in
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

**Returns**:

`Topic` object

<a id="quixstreams.app.Application.dataframe"></a>

#### Application.dataframe

```python
def dataframe(topic: Optional[Topic] = None,
              source: Optional[BaseSource] = None) -> StreamingDataFrame
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L593)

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

**Arguments**:

- `topic`: a `quixstreams.models.Topic` instance
to be used as an input topic.
- `source`: a `quixstreams.sources` "BaseSource" instance

**Returns**:

`StreamingDataFrame` object

<a id="quixstreams.app.Application.stop"></a>

#### Application.stop

```python
def stop(fail: bool = False)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L649)

Stop the internal poll loop and the message processing.

Only necessary when manually managing the lifecycle of the `Application` (
likely through some sort of threading).

To otherwise stop an application, either send a `SIGTERM` to the process
(like Kubernetes does) or perform a typical `KeyboardInterrupt` (`Ctrl+C`).

**Arguments**:

- `fail`: if True, signals that application is stopped due
to unhandled exception, and it shouldn't commit the current checkpoint.

<a id="quixstreams.app.Application.get_producer"></a>

#### Application.get\_producer

```python
def get_producer(transactional: bool = False) -> Producer
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L715)

Create and return a pre-configured Producer instance.

The Producer is initialized with params passed to Application.

It's useful for producing data to Kafka outside the standard Application processing flow,
(e.g. to produce test data into a topic).
Using this within the StreamingDataFrame functions is not recommended, as it creates a new Producer
instance each time, which is not optimized for repeated use in a streaming pipeline.

**Arguments**:

- `transactional`: if True, the producer will be configured to use transactions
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

<a id="quixstreams.app.Application.get_consumer"></a>

#### Application.get\_consumer

```python
def get_consumer(auto_commit_enable: bool = True) -> Consumer
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L783)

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

**Arguments**:

- `auto_commit_enable`: Enable or disable auto commit
Default - True

<a id="quixstreams.app.Application.clear_state"></a>

#### Application.clear\_state

```python
def clear_state()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L832)

Clear the state of the application.

<a id="quixstreams.app.Application.add_source"></a>

#### Application.add\_source

```python
def add_source(source: BaseSource, topic: Optional[Topic] = None) -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L838)

Add a source to the application.

Use when no transformations (which requires a `StreamingDataFrame`) are needed.

See :class:`quixstreams.sources.base.BaseSource` for more details.

**Arguments**:

- `source`: a :class:`quixstreams.sources.BaseSource` instance
- `topic`: the :class:`quixstreams.models.Topic` instance the source will produce to
Default - the topic generated by the `source.default_topic()` method.
Note: the names of default topics are prefixed with "source__".

<a id="quixstreams.app.Application.run"></a>

#### Application.run

```python
def run(dataframe: Optional[StreamingDataFrame] = None,
        timeout: float = 0.0,
        count: int = 0,
        collect: bool = True,
        metadata: bool = False) -> list[dict]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L872)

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

**Arguments**:

- `dataframe`: DEPRECATED - do not use; sdfs are now automatically tracked.
- `timeout`: maximum time to wait for a new message.
Default: 0.0 (infinite)
- `count`: stop the application after processing N outputs.
Default: 0 (infinite)
- `collect`: if True, collect the outputs and return them as a list of dictionaries
in the format defined by the `metadata` parameter.
This parameter is effective only when `timeout` or `count` are passed.
Default: `True`.
- `metadata`: if True, the collected outputs will contain values, keys,
timestamps, offsets, topics and partitions.
Otherwise, only values are collected.
This parameter is effective only if `collect=True` and `timeout` or `count` are passed.
Default - `False`.

<a id="quixstreams.app.ApplicationConfig"></a>

### ApplicationConfig

```python
class ApplicationConfig(BaseSettings)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L1410)

Immutable object holding the application configuration

For details see :class:`quixstreams.Application`

<a id="quixstreams.app.ApplicationConfig.settings_customise_sources"></a>

#### ApplicationConfig.settings\_customise\_sources

```python
@classmethod
def settings_customise_sources(
    cls, settings_cls: Type[PydanticBaseSettings],
    init_settings: PydanticBaseSettingsSource,
    env_settings: PydanticBaseSettingsSource,
    dotenv_settings: PydanticBaseSettingsSource,
    file_secret_settings: PydanticBaseSettingsSource
) -> Tuple[PydanticBaseSettingsSource, ...]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L1448)

Included to ignore reading/setting values from the environment

<a id="quixstreams.app.ApplicationConfig.copy"></a>

#### ApplicationConfig.copy

```python
def copy(**kwargs) -> "ApplicationConfig"
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L1461)

Update the application config and return a copy

<a id="quixstreams.app.resolve_transactional_id"></a>

#### resolve\_transactional\_id

```python
def resolve_transactional_id(transactional_id: Optional[str],
                             prefix: str) -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/app.py#L1501)

Utility function to resolve the transactional.id based
on existing config and provided prefix.

<a id="quixstreams.runtracker"></a>

## quixstreams.runtracker

<a id="quixstreams.runtracker.RunCollector"></a>

### RunCollector

```python
class RunCollector()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L15)

A simple sink to accumulate the outputs during the application run.

<a id="quixstreams.runtracker.RunTracker"></a>

### RunTracker

```python
class RunTracker()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L67)

<a id="quixstreams.runtracker.RunTracker.__init__"></a>

#### RunTracker.\_\_init\_\_

```python
def __init__()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L80)

Tracks the runtime status of an Application, along with managing variables
  associated with stopping the app based on a timeout or count.

Though intended for debugging, it is designed to minimize impact on
  normal Application operation.

<a id="quixstreams.runtracker.RunTracker.collected"></a>

#### RunTracker.collected

```python
@property
def collected() -> list[dict]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L92)

Get a list of results accumulated during the run

<a id="quixstreams.runtracker.RunTracker.stop"></a>

#### RunTracker.stop

```python
def stop()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L134)

Called when Application is stopped, or self._stop_checker condition is met.

<a id="quixstreams.runtracker.RunTracker.reset"></a>

#### RunTracker.reset

```python
def reset()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L140)

Resets all values required for re-running.

<a id="quixstreams.runtracker.RunTracker.update_status"></a>

#### RunTracker.update\_status

```python
def update_status()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L152)

Trigger stop if any stop conditions are met.

<a id="quixstreams.runtracker.RunTracker.set_as_running"></a>

#### RunTracker.set\_as\_running

```python
def set_as_running()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L159)

Called as part of Application.run() to initialize self.running.

<a id="quixstreams.runtracker.RunTracker.set_message_consumed"></a>

#### RunTracker.set\_message\_consumed

```python
def set_message_consumed(consumed: bool)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L168)

Sets the current message topic partition (if one was consumed)

<a id="quixstreams.runtracker.RunTracker.timeout_refresh"></a>

#### RunTracker.timeout\_refresh

```python
def timeout_refresh()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L174)

Timeout is refreshed when:
- Rebalance completes
- Recovery completes
- Any message is consumed (reset during timeout check)

<a id="quixstreams.runtracker.RunTracker.set_stop_condition"></a>

#### RunTracker.set\_stop\_condition

```python
def set_stop_condition(timeout: float = 0.0, count: int = 0)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/runtracker.py#L183)

Called as part of app.run(); this handles the users optional stop conditions.

<a id="quixstreams.sources.core"></a>

## quixstreams.sources.core

<a id="quixstreams.sources.core.kafka.checkpoint"></a>

## quixstreams.sources.core.kafka.checkpoint

<a id="quixstreams.sources.core.kafka.checkpoint.Checkpoint"></a>

### Checkpoint

```python
class Checkpoint(BaseCheckpoint)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/core/kafka/checkpoint.py#L15)

Checkpoint implementation used by the KafkaReplicatorSource

<a id="quixstreams.sources.core.kafka.checkpoint.Checkpoint.close"></a>

#### Checkpoint.close

```python
def close()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/core/kafka/checkpoint.py#L41)

Perform cleanup (when the checkpoint is empty) instead of committing.

Needed for exactly-once, as Kafka transactions are timeboxed. The abort
is bounded by ``flush_timeout`` so it cannot block the source's rebalance
callback past ``max.poll.interval.ms``: ``InternalProducer.abort_transaction``
is a shared retry loop, so an unbounded abort here would otherwise retry
for ~3x ``transaction.timeout.ms`` inside the callback.

<a id="quixstreams.sources.core.kafka.checkpoint.Checkpoint.commit"></a>

#### Checkpoint.commit

```python
def commit()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/core/kafka/checkpoint.py#L54)

Commit the checkpoint.

This method will:
 1. Flush the producer to ensure everything is delivered.
 2. Commit topic offsets.

<a id="quixstreams.sources.core.kafka"></a>

## quixstreams.sources.core.kafka

<a id="quixstreams.sources.core.kafka.kafka"></a>

## quixstreams.sources.core.kafka.kafka

<a id="quixstreams.sources.core.kafka.kafka.KafkaReplicatorSource"></a>

### KafkaReplicatorSource

```python
class KafkaReplicatorSource(Source)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/core/kafka/kafka.py#L28)

Source implementation that replicates a topic from a Kafka broker to your application broker.

Running multiple instances of this source is supported.

Example Snippet:

```python
from quixstreams import Application
from quixstreams.sources.kafka import KafkaReplicatorSource

app = Application(
    consumer_group="group",
)

source = KafkaReplicatorSource(
    name="source-second-kafka",
    app_config=app.config,
    topic="second-kafka-topic",
    broker_address="localhost:9092",
)

sdf = app.dataframe(source=source)
sdf = sdf.print()
app.run()
```

<a id="quixstreams.sources.core.kafka.kafka.KafkaReplicatorSource.__init__"></a>

#### KafkaReplicatorSource.\_\_init\_\_

```python
def __init__(
    name: str,
    app_config: "ApplicationConfig",
    topic: str,
    broker_address: Union[str, ConnectionConfig],
    auto_offset_reset: Optional[AutoOffsetReset] = "latest",
    consumer_extra_config: Optional[dict] = None,
    consumer_poll_timeout: Optional[float] = None,
    shutdown_timeout: float = 10,
    on_consumer_error: ConsumerErrorCallback = default_on_consumer_error,
    value_deserializer: DeserializerType = "json",
    key_deserializer: DeserializerType = "bytes",
    on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
    on_client_connect_failure: Optional[ClientConnectFailureCallback] = None
) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/core/kafka/kafka.py#L57)

**Arguments**:

- `name`: The source unique name.
It is used to generate the default topic name and consumer group name on the source broker.
Running multiple instances of `KafkaReplicatorSource` with the same name connected
to the same broker will make them share the same consumer group.
- `app_config`: The configuration of the application. Used by the source to connect to the application kafka broker.
- `topic`: The topic to replicate.
- `broker_address`: The connection settings for the source Kafka.
- `auto_offset_reset`: Consumer `auto.offset.reset` setting.
Default - Use the Application `auto_offset_reset` setting.
- `consumer_extra_config`: A dictionary with additional options that
will be passed to `confluent_kafka.Consumer` as is.
Default - `None`
- `consumer_poll_timeout`: timeout for `InternalConsumer.poll()`
Default - Use the Application `consumer_poll_timeout` setting.
- `shutdown_timeout`: Time in second the application waits for the source to gracefully shutdown.
- `on_consumer_error`: Triggered when the source `Consumer` fails to poll Kafka.
- `value_deserializer`: The default topic value deserializer, used by StreamingDataframe connected to the source.
Default - `json`
- `key_deserializer`: The default topic key deserializer, used by StreamingDataframe connected to the source.
Default - `json`
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.core.kafka.quix"></a>

## quixstreams.sources.core.kafka.quix

<a id="quixstreams.sources.core.kafka.quix.QuixEnvironmentSource"></a>

### QuixEnvironmentSource

```python
class QuixEnvironmentSource(KafkaReplicatorSource)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/core/kafka/quix.py#L22)

Source implementation that replicates a topic from a Quix Cloud environment to your application broker.
It can copy messages for development and testing without risking producing them back or affecting the consumer groups.

Running multiple instances of this source is supported.

Example Snippet:

```python
from quixstreams import Application
from quixstreams.sources.kafka import QuixEnvironmentSource

app = Application(
    consumer_group="group",
)

source = QuixEnvironmentSource(
    name="source-quix",
    app_config=app.config,
    quix_workspace_id="WORKSPACE_ID",
    quix_sdk_token="WORKSPACE_SDK_TOKEN",
    topic="quix-source-topic",
)

sdf = app.dataframe(source=source)
sdf = sdf.print()
app.run()
```

<a id="quixstreams.sources.core.kafka.quix.QuixEnvironmentSource.__init__"></a>

#### QuixEnvironmentSource.\_\_init\_\_

```python
def __init__(
    name: str,
    app_config: "ApplicationConfig",
    topic: str,
    quix_sdk_token: str,
    quix_workspace_id: str,
    quix_portal_api: str,
    auto_offset_reset: Optional[AutoOffsetReset] = None,
    consumer_extra_config: Optional[dict] = None,
    consumer_poll_timeout: Optional[float] = None,
    shutdown_timeout: float = 10,
    on_consumer_error: ConsumerErrorCallback = default_on_consumer_error,
    value_deserializer: DeserializerType = "json",
    key_deserializer: DeserializerType = "bytes",
    on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
    on_client_connect_failure: Optional[ClientConnectFailureCallback] = None
) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/core/kafka/quix.py#L53)

**Arguments**:

- `quix_workspace_id`: The Quix workspace ID of the source environment.
- `quix_sdk_token`: Quix cloud sdk token used to connect to the source environment.
- `quix_portal_api`: The Quix portal API URL of the source environment.
Default - `Quix__Portal__Api` environment variable or Quix cloud production URL

For other parameters See `quixstreams.sources.kafka.KafkaReplicatorSource`

<a id="quixstreams.sources.core.csv"></a>

## quixstreams.sources.core.csv

<a id="quixstreams.sources.core.csv.CSVSource"></a>

### CSVSource

```python
class CSVSource(Source)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/core/csv.py#L13)

<a id="quixstreams.sources.core.csv.CSVSource.__init__"></a>

#### CSVSource.\_\_init\_\_

```python
def __init__(path: Union[str, Path],
             name: str,
             key_extractor: Optional[Callable[[dict], Union[str,
                                                            bytes]]] = None,
             timestamp_extractor: Optional[Callable[[dict], int]] = None,
             delay: float = 0,
             shutdown_timeout: float = 10,
             dialect: str = "excel") -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/core/csv.py#L14)

A base CSV source that reads data from a CSV file and produces rows

to the Kafka topic in JSON format.

Quoted fields preserve embedded CR, LF, and CRLF characters.

**Arguments**:

- `path`: a path to the CSV file.
- `name`: a unique name for the Source.
It is used as a part of the default topic name.
- `key_extractor`: an optional callable to extract the message key from the row.
It must return either `str` or `bytes`.
If empty, the Kafka messages will be produced without keys.
Default - `None`.
- `timestamp_extractor`: an optional callable to extract the message timestamp from the row.
It must return time in milliseconds as `int`.
If empty, the current epoch will be used.
Default - `None`
- `delay`: an optional delay after producing each row for stream simulation.
Default - `0`.
- `shutdown_timeout`: Time in second the application waits for the source to gracefully shut down.
- `dialect`: a CSV dialect to use. It affects quoting and delimiters.
See the ["csv" module docs](https://docs.python.org/3/library/csv.html#csv-fmt-params) for more info.
Default - `"excel"`.

<a id="quixstreams.sources"></a>

## quixstreams.sources

<a id="quixstreams.sources.community.mysql_cdc_lite.mysql_cdc_lite"></a>

## quixstreams.sources.community.mysql\_cdc\_lite.mysql\_cdc\_lite

A minimal MySQL CDC source: binlog streaming only.

The server prerequisites it relies on and does not check are listed in
`docs/connectors/sources/mysql-cdc-lite-source.md`.

<a id="quixstreams.sources.community.mysql_cdc_lite.mysql_cdc_lite.MySqlCdcLiteError"></a>

### MySqlCdcLiteError

```python
class MySqlCdcLiteError(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/mysql_cdc_lite/mysql_cdc_lite.py#L72)

Raised for a configuration mistake this source can name.

<a id="quixstreams.sources.community.mysql_cdc_lite.mysql_cdc_lite.MySqlCdcLiteSource"></a>

### MySqlCdcLiteSource

```python
class MySqlCdcLiteSource(StatefulSource)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/mysql_cdc_lite/mysql_cdc_lite.py#L237)

NOTE: Requires `pip install quixstreams[mysql]` to work.

Stream row-level changes from one MySQL table to a Kafka topic.

Binlog streaming only: there is no initial snapshot, so the topic begins at the
server's binlog position when the source first starts and carries every change
from that point on. A restart resumes from the committed position, so changes made
while the source was down arrive when it comes back.

Provides "at-least-once" guarantees: the binlog position is committed only after
the changes it covers have been flushed, so a crash between the two replays the
last batch. Consumers must deduplicate on the primary-key columns inside
`columnvalues`/`oldkeys` together with `kind`. Every message is keyed
`"<database>.<table>"`, so all changes to one table land on one partition and stay
in binlog order.

Run it with exactly one replica: the replication client id is derived from `name`,
`database` and `table`, so two replicas derive the same id and MySQL evicts them in
turn.

This source checks `binlog_format = ROW` and that the table exists, and nothing
else. The server settings and grants it assumes, and what each one looks like
downstream when it is wrong, are in the connector docs page.

Example Usage:

```python
from quixstreams import Application
from quixstreams.sources.community.mysql_cdc_lite import MySqlCdcLiteSource


source = MySqlCdcLiteSource(
    host="localhost",
    port=3306,
    user="cdc_user",
    password="cdc_password",
    database="test_database",
    table="test_table",
)

app = Application(broker_address="localhost:9092", consumer_group="mysql-cdc")
sdf = app.dataframe(source=source).print(metadata=True)

if __name__ == "__main__":
    app.run()
```

<a id="quixstreams.sources.community.mysql_cdc_lite.mysql_cdc_lite.MySqlCdcLiteSource.__init__"></a>

#### MySqlCdcLiteSource.\_\_init\_\_

```python
def __init__(host: str,
             user: str,
             password: str,
             database: str,
             table: str,
             port: int = 3306,
             commit_interval: float = 5.0,
             tls: Union[bool, str] = True,
             name: Optional[str] = None,
             shutdown_timeout: float = 10,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/mysql_cdc_lite/mysql_cdc_lite.py#L287)

**Arguments**:

- `host`: MySQL server hostname to replicate from.
- `user`: MySQL username. Needs REPLICATION SLAVE, REPLICATION CLIENT and
SELECT on the table.
- `password`: MySQL password.
- `database`: database (schema) containing the table.
- `table`: table to stream changes from.
- `port`: MySQL server port.
Default - `3306`.
- `commit_interval`: how often (seconds) to produce the buffered changes and
commit the binlog position they cover. The source reads at the start and at
the end of each interval, so it bounds the delay between a change and its
message; one read may itself run for an interval on a busy server.
Default - `5.0`.
- `tls`: how to connect to MySQL. `True` encrypts without verifying the
server certificate; a path to a CA file encrypts and verifies the
certificate and the hostname against it; `False` connects in plaintext.
Default - `True`.
- `name`: the source unique name. It is used to generate the default topic
name, the state store name and the derived replication client id; renaming
a source therefore resets its committed position.
Default - `mysql_cdc_lite_<database>_<table>`.
- `shutdown_timeout`: Time in second the application waits for the source to
gracefully shutdown.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.community.mysql_cdc_lite.mysql_cdc_lite.MySqlCdcLiteSource.default_topic"></a>

#### MySqlCdcLiteSource.default\_topic

```python
def default_topic() -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/mysql_cdc_lite/mysql_cdc_lite.py#L363)

**Returns**:

a topic named after the source, string keys and JSON values.

<a id="quixstreams.sources.community.mysql_cdc_lite.mysql_cdc_lite.MySqlCdcLiteSource.setup"></a>

#### MySqlCdcLiteSource.setup

```python
def setup() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/mysql_cdc_lite/mysql_cdc_lite.py#L373)

**Raises**:

- `MySqlCdcLiteError`: if the server writes anything but row images, which
leaves nothing in the binary log for this source to read, or if the table
is not there to read it from.

<a id="quixstreams.sources.community.mysql_cdc_lite.mysql_cdc_lite.MySqlCdcLiteSource.run"></a>

#### MySqlCdcLiteSource.run

```python
def run() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/mysql_cdc_lite/mysql_cdc_lite.py#L409)

Stream changes until the source is asked to stop, or the retries run out.

<a id="quixstreams.sources.community.mysql_cdc_lite"></a>

## quixstreams.sources.community.mysql\_cdc\_lite

<a id="quixstreams.sources.community.kinesis.kinesis"></a>

## quixstreams.sources.community.kinesis.kinesis

<a id="quixstreams.sources.community.kinesis.kinesis.KinesisSource"></a>

### KinesisSource

```python
class KinesisSource(StatefulSource)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/kinesis/kinesis.py#L22)

NOTE: Requires `pip install quixstreams[kinesis]` to work.

This source reads data from an Amazon Kinesis stream, dumping it to a
kafka topic using desired `StreamingDataFrame`-based transformations.

Provides "at-least-once" guarantees.

The incoming message value will be in bytes, so transform in your SDF accordingly.

Example Usage:

```python
from quixstreams import Application
from quixstreams.sources.community.kinesis import KinesisSource


kinesis = KinesisSource(
    stream_name="<YOUR STREAM>",
    aws_access_key_id="<YOUR KEY ID>",
    aws_secret_access_key="<YOUR SECRET KEY>",
    aws_region="<YOUR REGION>",
    auto_offset_reset="earliest",  # start from the beginning of the stream (vs end)
)

app = Application(
    broker_address="<YOUR BROKER INFO>",
    consumer_group="<YOUR GROUP>",
)

sdf = app.dataframe(source=kinesis).print(metadata=True)
# YOUR LOGIC HERE!

if __name__ == "__main__":
    app.run()
```

<a id="quixstreams.sources.community.kinesis.kinesis.KinesisSource.__init__"></a>

#### KinesisSource.\_\_init\_\_

```python
def __init__(
        stream_name: str,
        aws_region: Optional[str] = getenv("AWS_REGION"),
        aws_access_key_id: Optional[str] = getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key: Optional[str] = getenv("AWS_SECRET_ACCESS_KEY"),
        aws_endpoint_url: Optional[str] = getenv("AWS_ENDPOINT_URL_KINESIS"),
        shutdown_timeout: float = 10,
        auto_offset_reset: AutoOffsetResetType = "latest",
        max_records_per_shard: int = 1000,
        commit_interval: float = 5.0,
        retry_backoff_secs: float = 5.0,
        on_client_connect_success: Optional[
            ClientConnectSuccessCallback] = None,
        on_client_connect_failure: Optional[
            ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/kinesis/kinesis.py#L61)

**Arguments**:

- `stream_name`: name of the desired Kinesis stream to consume.
- `aws_region`: The AWS region.
NOTE: can alternatively set the AWS_REGION environment variable
- `aws_access_key_id`: the AWS access key ID.
NOTE: can alternatively set the AWS_ACCESS_KEY_ID environment variable
- `aws_secret_access_key`: the AWS secret access key.
NOTE: can alternatively set the AWS_SECRET_ACCESS_KEY environment variable
- `aws_endpoint_url`: the endpoint URL to use; only required for connecting
to a locally hosted Kinesis.
NOTE: can alternatively set the AWS_ENDPOINT_URL_KINESIS environment variable
- `shutdown_timeout`: 
- `auto_offset_reset`: When no previous offset has been recorded, whether to
start from the beginning ("earliest") or end ("latest") of the stream.
- `max_records_per_shard`: During round-robin consumption, how many records
to consume per shard (partition) per consume (NOT per-commit).
- `commit_interval`: the time between commits
- `retry_backoff_secs`: how long to back off from doing HTTP calls for a
shard when Kinesis consumer encounters handled/expected errors.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.community.kinesis"></a>

## quixstreams.sources.community.kinesis

<a id="quixstreams.sources.community.kinesis.consumer"></a>

## quixstreams.sources.community.kinesis.consumer

<a id="quixstreams.sources.community.kinesis.consumer.KinesisStreamShardsNotFound"></a>

### KinesisStreamShardsNotFound

```python
class KinesisStreamShardsNotFound(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/kinesis/consumer.py#L26)

Raised when the Kinesis Stream has no shards

<a id="quixstreams.sources.community.kinesis.consumer.KinesisConsumer"></a>

### KinesisConsumer

```python
class KinesisConsumer()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/kinesis/consumer.py#L61)

Consume all shards for a given Kinesis stream in a batched, round-robin fashion.
Also handles checkpointing of said stream (requires a `KinesisCheckpointer`).

<a id="quixstreams.sources.community.kinesis.consumer.KinesisConsumer.process_shards"></a>

#### KinesisConsumer.process\_shards

```python
def process_shards()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/kinesis/consumer.py#L88)

Process records from the Stream shards one by one and checkpoint their
sequence numbers.

<a id="quixstreams.sources.community.kinesis.consumer.KinesisConsumer.commit"></a>

#### KinesisConsumer.commit

```python
def commit(force: bool = False)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/kinesis/consumer.py#L102)

Commit the checkpoint and save the progress of the

<a id="quixstreams.sources.community.pandas"></a>

## quixstreams.sources.community.pandas

<a id="quixstreams.sources.community.pandas.PandasDataFrameSource"></a>

### PandasDataFrameSource

```python
class PandasDataFrameSource(Source)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pandas.py#L20)

<a id="quixstreams.sources.community.pandas.PandasDataFrameSource.__init__"></a>

#### PandasDataFrameSource.\_\_init\_\_

```python
def __init__(df: pd.DataFrame,
             key_column: str,
             timestamp_column: str = None,
             delay: float = 0,
             shutdown_timeout: float = 10,
             keep_meta_as_values: bool = True,
             name: str = "pandas-dataframe-source") -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pandas.py#L21)

A source that reads data from a pandas.DataFrame and produces rows to a Kafka topic in JSON format.

**Arguments**:

- `df`: the pandas.DataFrame object to read data from.
- `key_column`: a column name that contains the messages keys.
The values in dataframe[key_column] must be either strings or `None`.
- `timestamp_column`: an optional argument to specify a dataframe column that contains the messages timestamps.
The values in dataframe[timestamp_column] must be time in milliseconds as `int`.
If empty, the current epoch will be used.
Default - `None`
- `name`: a unique name for the Source, used as a part of the default topic name.
Default - `"pandas-dataframe-source"`.
- `delay`: an optional delay after producing each row for stream simulation.
Default - `0`.
- `shutdown_timeout`: Time in seconds the application waits for the source to gracefully shut down.
- `keep_meta_as_values`: Whether to keep metadata (timestamp_column and key_column) as-values data too.
If True, timestamp and key columns are passed both as metadata and values in the message.
If False, timestamp and key columns are passed only as the message's metadata.
Default - `True`.

<a id="quixstreams.sources.community.pandas.PandasDataFrameSource.run"></a>

#### PandasDataFrameSource.run

```python
def run()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pandas.py#L107)

Produces data from the DataFrame row by row.

<a id="quixstreams.sources.community.file.formats.parquet"></a>

## quixstreams.sources.community.file.formats.parquet

<a id="quixstreams.sources.community.file.formats"></a>

## quixstreams.sources.community.file.formats

<a id="quixstreams.sources.community.file.formats.json"></a>

## quixstreams.sources.community.file.formats.json

<a id="quixstreams.sources.community.file.formats.json.JSONFormat"></a>

### JSONFormat

```python
class JSONFormat(Format)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/formats/json.py#L12)

<a id="quixstreams.sources.community.file.formats.json.JSONFormat.__init__"></a>

#### JSONFormat.\_\_init\_\_

```python
def __init__(compression: Optional[CompressionName],
             loads: Optional[Callable[[str], dict]] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/formats/json.py#L13)

Read a JSON-formatted file (along with decompressing it).

**Arguments**:

- `compression`: the compression type used on the file
- `loads`: A custom function to deserialize objects to the expected dict
with {_key: str, _value: dict, _timestamp: int}.

<a id="quixstreams.sources.community.file.formats.base"></a>

## quixstreams.sources.community.file.formats.base

<a id="quixstreams.sources.community.file.formats.base.Format"></a>

### Format

```python
class Format(ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/formats/base.py#L13)

Base class for reading files serialized by the Quix Streams File Sink
Connector.

Formats include things like JSON, Parquet, etc.

Also handles different compression types.

<a id="quixstreams.sources.community.file.formats.base.Format.__init__"></a>

#### Format.\_\_init\_\_

```python
@abstractmethod
def __init__(compression: Optional[CompressionName] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/formats/base.py#L24)

super().__init__() this for a usable init.

<a id="quixstreams.sources.community.file.formats.base.Format.deserialize"></a>

#### Format.deserialize

```python
@abstractmethod
def deserialize(filestream: BinaryIO) -> Iterable[dict]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/formats/base.py#L33)

Parse a filelike byte stream into a collection of records

using the designated format's deserialization approach.

The opening, decompression, and closing of the byte stream's origin is handled
automatically.

The iterable should output dicts with the following data/naming structure:
{_key: str, _value: dict, _timestamp: int}.

**Arguments**:

- `filestream`: a filelike byte stream (such as `f` from `f = open(file)`)

<a id="quixstreams.sources.community.file.local"></a>

## quixstreams.sources.community.file.local

<a id="quixstreams.sources.community.file.local.LocalFileSource"></a>

### LocalFileSource

```python
class LocalFileSource(FileSource)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/local.py#L20)

A source for extracting records stored within files in a local filesystem.

It recursively iterates from the provided path (file or folder) and
processes all found files by parsing and producing the given records contained
in each file as individual messages to a kafka topic (same topic for all).

<a id="quixstreams.sources.community.file.local.LocalFileSource.__init__"></a>

#### LocalFileSource.\_\_init\_\_

```python
def __init__(filepath: Union[str, Path],
             key_setter: Optional[Callable[[object], object]] = None,
             value_setter: Optional[Callable[[object], object]] = None,
             timestamp_setter: Optional[Callable[[object], int]] = None,
             file_format: Union[Format, FormatName] = "json",
             compression: Optional[CompressionName] = None,
             has_partition_folders: bool = False,
             replay_speed: float = 1.0,
             name: Optional[str] = None,
             shutdown_timeout: float = 30,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/local.py#L29)

**Arguments**:

- `filepath`: folder to recursively iterate from (a file will be used directly).
- `key_setter`: sets the kafka message key for a record in the file.
- `value_setter`: sets the kafka message value for a record in the file.
- `timestamp_setter`: sets the kafka message timestamp for a record in the file.
- `file_format`: what format the files are stored as (ex: "json").
- `compression`: what compression was used on the files, if any (ex. "gzip").
- `has_partition_folders`: whether files are nested within partition folders.
If True, FileSource will match the output topic partition count with it.
Set this flag to True if Quix Streams FileSink was used to dump data.
Note: messages will only align with these partitions if original key is used.
Example structure - a 2 partition topic (0, 1):
[/topic/0/file_0.ext, /topic/0/file_1.ext, /topic/1/file_0.ext]
- `replay_speed`: Produce messages with this speed multiplier, which
roughly reflects the time "delay" between the original message producing.
Use any float >= 0, where 0 is no delay, and 1 is the original speed.
NOTE: Time delay will only be accurate per partition, NOT overall.
- `name`: The name of the Source application (Default: last folder name).
- `shutdown_timeout`: Time in seconds the application waits for the source
to gracefully shut down.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.community.file.azure"></a>

## quixstreams.sources.community.file.azure

<a id="quixstreams.sources.community.file.azure.AzureFileSource"></a>

### AzureFileSource

```python
class AzureFileSource(FileSource)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/azure.py#L36)

A source for extracting records stored within files in an Azure Filestore container.

It recursively iterates from the provided path (file or folder) and
processes all found files by parsing and producing the given records contained
in each file as individual messages to a kafka topic (same topic for all).

<a id="quixstreams.sources.community.file.azure.AzureFileSource.__init__"></a>

#### AzureFileSource.\_\_init\_\_

```python
def __init__(connection_string: str,
             container: str,
             filepath: Union[str, Path],
             key_setter: Optional[Callable[[object], object]] = None,
             value_setter: Optional[Callable[[object], object]] = None,
             timestamp_setter: Optional[Callable[[object], int]] = None,
             file_format: Union[Format, FormatName] = "json",
             compression: Optional[CompressionName] = None,
             has_partition_folders: bool = False,
             replay_speed: float = 1.0,
             name: Optional[str] = None,
             shutdown_timeout: float = 30,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/azure.py#L45)

**Arguments**:

- `connection_string`: Azure client authentication string.
- `container`: Azure container name.
- `filepath`: folder to recursively iterate from (a file will be used directly).
- `key_setter`: sets the kafka message key for a record in the file.
- `value_setter`: sets the kafka message value for a record in the file.
- `timestamp_setter`: sets the kafka message timestamp for a record in the file.
- `file_format`: what format the files are stored as (ex: "json").
- `compression`: what compression was used on the files, if any (ex. "gzip").
- `has_partition_folders`: whether files are nested within partition folders.
If True, FileSource will match the output topic partition count with it.
Set this flag to True if Quix Streams FileSink was used to dump data.
Note: messages will only align with these partitions if original key is used.
Example structure - a 2 partition topic (0, 1):
[/topic/0/file_0.ext, /topic/0/file_1.ext, /topic/1/file_0.ext]
- `replay_speed`: Produce messages with this speed multiplier, which
roughly reflects the time "delay" between the original message producing.
Use any float >= 0, where 0 is no delay, and 1 is the original speed.
NOTE: Time delay will only be accurate per partition, NOT overall.
- `name`: The name of the Source application (Default: last folder name).
- `shutdown_timeout`: Time in seconds the application waits for the source
to gracefully shut down.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.community.file.azure.AzureFileSource.file_partition_counter"></a>

#### AzureFileSource.file\_partition\_counter

```python
def file_partition_counter() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/azure.py#L135)

This is a simplified version of the recommended way to retrieve folder
names based on the azure SDK docs examples.

<a id="quixstreams.sources.community.file"></a>

## quixstreams.sources.community.file

<a id="quixstreams.sources.community.file.components"></a>

## quixstreams.sources.community.file.components

<a id="quixstreams.sources.community.file.components.file_deserializer"></a>

## quixstreams.sources.community.file.components.file\_deserializer

<a id="quixstreams.sources.community.file.components.file_deserializer.raw_filestream_deserializer"></a>

#### raw\_filestream\_deserializer

```python
def raw_filestream_deserializer(
    formatter: Union[Format,
                     FormatName], compression: Optional[CompressionName]
) -> Callable[[BinaryIO], Iterable[object]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/components/file_deserializer.py#L9)

Returns a Callable that can deserialize a filestream into some form of iterable.

<a id="quixstreams.sources.community.file.components.file_fetcher"></a>

## quixstreams.sources.community.file.components.file\_fetcher

<a id="quixstreams.sources.community.file.components.file_fetcher.FileFetcher"></a>

### FileFetcher

```python
class FileFetcher()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/components/file_fetcher.py#L11)

Serves a file's content as a stream while downloading another in the background.

<a id="quixstreams.sources.community.file.s3"></a>

## quixstreams.sources.community.file.s3

<a id="quixstreams.sources.community.file.s3.S3FileSource"></a>

### S3FileSource

```python
class S3FileSource(FileSource)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/s3.py#L38)

A source for extracting records stored within files in an S3 bucket location.

It recursively iterates from the provided path (file or folder) and
processes all found files by parsing and producing the given records contained
in each file as individual messages to a kafka topic (same topic for all).

<a id="quixstreams.sources.community.file.s3.S3FileSource.__init__"></a>

#### S3FileSource.\_\_init\_\_

```python
def __init__(
        filepath: Union[str, Path],
        bucket: str,
        region_name: Optional[str] = getenv("AWS_REGION"),
        aws_access_key_id: Optional[str] = getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key: Optional[str] = getenv("AWS_SECRET_ACCESS_KEY"),
        endpoint_url: Optional[str] = getenv("AWS_ENDPOINT_URL_S3"),
        key_setter: Optional[Callable[[object], object]] = None,
        value_setter: Optional[Callable[[object], object]] = None,
        timestamp_setter: Optional[Callable[[object], int]] = None,
        has_partition_folders: bool = False,
        file_format: Union[Format, FormatName] = "json",
        compression: Optional[CompressionName] = None,
        replay_speed: float = 1.0,
        name: Optional[str] = None,
        shutdown_timeout: float = 30,
        on_client_connect_success: Optional[
            ClientConnectSuccessCallback] = None,
        on_client_connect_failure: Optional[
            ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/s3.py#L47)

**Arguments**:

- `filepath`: folder to recursively iterate from (a file will be used directly).
- `bucket`: The S3 bucket name only (ex: 'your-bucket').
- `region_name`: The AWS region.
NOTE: can alternatively set the AWS_REGION environment variable
- `aws_access_key_id`: the AWS access key ID.
NOTE: can alternatively set the AWS_ACCESS_KEY_ID environment variable
- `aws_secret_access_key`: the AWS secret access key.
NOTE: can alternatively set the AWS_SECRET_ACCESS_KEY environment variable
- `endpoint_url`: the endpoint URL to use; only required for connecting
to a locally hosted S3.
NOTE: can alternatively set the AWS_ENDPOINT_URL_S3 environment variable
- `key_setter`: sets the kafka message key for a record in the file.
- `value_setter`: sets the kafka message value for a record in the file.
- `timestamp_setter`: sets the kafka message timestamp for a record in the file.
- `file_format`: what format the files are stored as (ex: "json").
- `compression`: what compression was used on the files, if any (ex. "gzip").
- `has_partition_folders`: whether files are nested within partition folders.
If True, FileSource will match the output topic partition count with it.
Set this flag to True if Quix Streams FileSink was used to dump data.
Note: messages will only align with these partitions if original key is used.
Example structure - a 2 partition topic (0, 1):
[/topic/0/file_0.ext, /topic/0/file_1.ext, /topic/1/file_0.ext]
- `replay_speed`: Produce messages with this speed multiplier, which
roughly reflects the time "delay" between the original message producing.
Use any float >= 0, where 0 is no delay, and 1 is the original speed.
NOTE: Time delay will only be accurate per partition, NOT overall.
- `name`: The name of the Source application (Default: last folder name).
- `shutdown_timeout`: Time in seconds the application waits for the source
to gracefully shut down.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.community.file.compressions.gzip"></a>

## quixstreams.sources.community.file.compressions.gzip

<a id="quixstreams.sources.community.file.compressions"></a>

## quixstreams.sources.community.file.compressions

<a id="quixstreams.sources.community.file.compressions.base"></a>

## quixstreams.sources.community.file.compressions.base

<a id="quixstreams.sources.community.file.base"></a>

## quixstreams.sources.community.file.base

<a id="quixstreams.sources.community.file.base.FileSource"></a>

### FileSource

```python
class FileSource(Source)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/base.py#L23)

An interface for extracting records using a file-based client.

It recursively iterates from a provided path (file or folder) and
processes all found files by parsing and producing the given records contained
in each file as individual messages to a kafka topic.

Requires defining methods for navigating folders and retrieving/opening raw
files for the respective client.

When these abstract methods are defined, a FileSource will be able to:
1. Prepare a list of files to download, and retrieve them sequentially
2. Retrieve file contents asynchronously by downloading the upcoming one in the
    background
3. Decompress and deserialize the current file to loop through its records
4. Apply a replay delay for each contained record based on previous record
5. Serialize and produce respective messages to Kafka based on provided `setters`

<a id="quixstreams.sources.community.file.base.FileSource.__init__"></a>

#### FileSource.\_\_init\_\_

```python
def __init__(filepath: Union[str, Path],
             key_setter: Optional[Callable[[object], object]] = None,
             value_setter: Optional[Callable[[object], object]] = None,
             timestamp_setter: Optional[Callable[[object], int]] = None,
             file_format: Union[Format, FormatName] = "json",
             compression: Optional[CompressionName] = None,
             has_partition_folders: bool = False,
             replay_speed: float = 1.0,
             name: Optional[str] = None,
             shutdown_timeout: float = 30,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/base.py#L43)

**Arguments**:

- `filepath`: folder to recursively iterate from (a file will be used directly).
- `key_setter`: sets the kafka message key for a record in the file.
- `value_setter`: sets the kafka message value for a record in the file.
- `timestamp_setter`: sets the kafka message timestamp for a record in the file.
- `file_format`: what format the files are stored as (ex: "json").
- `compression`: what compression was used on the files, if any (ex. "gzip").
- `has_partition_folders`: whether files are nested within partition folders.
If True, FileSource will match the output topic partition count with it.
Set this flag to True if Quix Streams FileSink was used to dump data.
Note: messages will only align with these partitions if original key is used.
Example structure - a 2 partition topic (0, 1):
[/topic/0/file_0.ext, /topic/0/file_1.ext, /topic/1/file_0.ext]
- `replay_speed`: Produce messages with this speed multiplier, which
roughly reflects the time "delay" between the original message producing.
Use any float >= 0, where 0 is no delay, and 1 is the original speed.
NOTE: Time delay will only be accurate per partition, NOT overall.
- `name`: The name of the Source application (Default: last folder name).
- `shutdown_timeout`: Time in seconds the application waits for the source
to gracefully shut down.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.community.file.base.FileSource.get_file_list"></a>

#### FileSource.get\_file\_list

```python
@abstractmethod
def get_file_list(filepath: Path) -> Iterable[Path]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/base.py#L106)

Find all files/"blobs" starting from a root folder.

Each item in the iterable should be a resolvable filepath.

**Arguments**:

- `filepath`: a starting filepath

**Returns**:

an iterable will all desired files in their desired processing order

<a id="quixstreams.sources.community.file.base.FileSource.read_file"></a>

#### FileSource.read\_file

```python
@abstractmethod
def read_file(filepath: Path) -> BinaryIO
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/base.py#L117)

Returns a filepath as an unaltered, open filestream.

Result should be ready for deserialization (and/or decompression).

<a id="quixstreams.sources.community.file.base.FileSource.process_record"></a>

#### FileSource.process\_record

```python
def process_record(record: object)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/base.py#L124)

Applies replay delay, serializes the record, and produces it to Kafka.

<a id="quixstreams.sources.community.file.base.FileSource.file_partition_counter"></a>

#### FileSource.file\_partition\_counter

```python
def file_partition_counter() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/base.py#L166)

Can optionally define a way of counting folders to intelligently
set the "default_topic" partition count to match partition folder count.

If defined, class flag "has_partition_folders" can then be set to employ it.

It is not required since this operation may not be easy to implement, and the
file structure may not be used outside Quix Streams FileSink.

Example structure with 2 partitions (0,1):
```
topic_name/
├── 0/               # partition 0
│   ├── file_a.ext
│   └── file_b.ext
└── 1/               # partition 1
    ├── file_x.ext
    └── file_y.ext
```

<a id="quixstreams.sources.community.file.base.FileSource.default_topic"></a>

#### FileSource.default\_topic

```python
def default_topic() -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/file/base.py#L192)

Optionally allows the file structure to define the partition count for the

internal topic with file_partition_counter (instead of the default of 1).

**Returns**:

the default topic with optionally altered partition count

<a id="quixstreams.sources.community"></a>

## quixstreams.sources.community

This module contains Sources developed and maintained by the members of Quix Streams community.

<a id="quixstreams.sources.community.mqtt"></a>

## quixstreams.sources.community.mqtt

<a id="quixstreams.sources.community.mqtt.MQTTSource"></a>

### MQTTSource

```python
class MQTTSource(Source)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/mqtt.py#L56)

A source that reads messages from an MQTT broker.

<a id="quixstreams.sources.community.mqtt.MQTTSource.__init__"></a>

#### MQTTSource.\_\_init\_\_

```python
def __init__(
        topic: str,
        client_id: str,
        server: str,
        port: int,
        username: str = None,
        password: str = None,
        version: ProtocolVersion = "3.1.1",
        tls_enabled: bool = True,
        key_setter: MqttKeyValueSetter = _default_key_setter,
        value_setter: MqttKeyValueSetter = _default_value_setter,
        timestamp_setter: MqttTimestampSetter = _default_timestamp_setter,
        payload_deserializer: Optional[Callable[[Any],
                                                Any]] = _default_deserializer,
        qos: Literal[0, 1] = 1,
        on_client_connect_success: Optional[
            ClientConnectSuccessCallback] = None,
        on_client_connect_failure: Optional[
            ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/mqtt.py#L61)

**Arguments**:

- `topic`: MQTT source topic.
To consume from a base/prefix, use '#' as a wildcard i.e. my-topic-base/#
- `client_id`: MQTT client identifier.
- `server`: MQTT broker server address.
- `port`: MQTT broker server port.
- `username`: Username for MQTT broker authentication. Default = None
- `password`: Password for MQTT broker authentication. Default = None
- `version`: MQTT protocol version ("3.1", "3.1.1", or "5"). Defaults to 3.1.1
- `tls_enabled`: Whether to use TLS encryption. Default = True
- `payload_deserializer`: An optional payload deserializer.
Useful when payloads are used by key, value, or timestamp setters.
Used with default configuration, but can be set to None if not needed.
- `qos`: Quality of Service level (0 or 1; 2 not yet supported) Default = 1.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.community.pubsub"></a>

## quixstreams.sources.community.pubsub

<a id="quixstreams.sources.community.pubsub.consumer"></a>

## quixstreams.sources.community.pubsub.consumer

<a id="quixstreams.sources.community.pubsub.consumer.PubSubSubscriptionNotFound"></a>

### PubSubSubscriptionNotFound

```python
class PubSubSubscriptionNotFound(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pubsub/consumer.py#L28)

Raised when an expected subscription does not exist

<a id="quixstreams.sources.community.pubsub.consumer.PubSubConsumer"></a>

### PubSubConsumer

```python
class PubSubConsumer()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pubsub/consumer.py#L32)

<a id="quixstreams.sources.community.pubsub.consumer.PubSubConsumer.poll_and_process"></a>

#### PubSubConsumer.poll\_and\_process

```python
def poll_and_process(timeout: Optional[float] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pubsub/consumer.py#L103)

This uses the asynchronous puller to retrieve and handle a message with its
assigned callback.

Committing is a separate step.

<a id="quixstreams.sources.community.pubsub.consumer.PubSubConsumer.poll_and_process_batch"></a>

#### PubSubConsumer.poll\_and\_process\_batch

```python
def poll_and_process_batch()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pubsub/consumer.py#L120)

Polls and processes until either the max_batch_size or batch_timeout is reached.

<a id="quixstreams.sources.community.pubsub.consumer.PubSubConsumer.subscribe"></a>

#### PubSubConsumer.subscribe

```python
def subscribe()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pubsub/consumer.py#L132)

Asynchronous subscribers require subscribing (synchronous do not).

NOTE: This will not detect whether the subscription exists.

<a id="quixstreams.sources.community.pubsub.consumer.PubSubConsumer.handle_subscription"></a>

#### PubSubConsumer.handle\_subscription

```python
def handle_subscription() -> Subscription
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pubsub/consumer.py#L142)

Handles subscription management in one place.

Subscriptions work similarly to Kafka consumer groups.

- Each topic can have multiple subscriptions (consumer group ~= subscription).

- A subscription can have multiple subscribers (similar to consumers in a group).

- NOTE: exactly-once adds message methods (ack_with_response) when enabled.

<a id="quixstreams.sources.community.pubsub.pubsub"></a>

## quixstreams.sources.community.pubsub.pubsub

<a id="quixstreams.sources.community.pubsub.pubsub.PubSubSource"></a>

### PubSubSource

```python
class PubSubSource(Source)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pubsub/pubsub.py#L20)

This source enables reading from a Google Cloud Pub/Sub topic,
dumping it to a kafka topic using desired SDF-based transformations.

Provides "at-least-once" guarantees.

Currently, forwarding message keys ("ordered messages" in Pub/Sub) is unsupported.

The incoming message value will be in bytes, so transform in your SDF accordingly.

Example Usage:

```python
from quixstreams import Application
from quixstreams.sources.community.pubsub import PubSubSource
from os import environ

source = PubSubSource(
    # Suggested: pass JSON-formatted credentials from an environment variable.
    service_account_json = environ["PUBSUB_SERVICE_ACCOUNT_JSON"],
    project_id="<project ID>",
    topic_id="<topic ID>",  # NOTE: NOT the full /x/y/z path!
    subscription_id="<subscription ID>",  # NOTE: NOT the full /x/y/z path!
    create_subscription=True,
)
app = Application(
    broker_address="localhost:9092",
    auto_offset_reset="earliest",
    consumer_group="gcp",
    loglevel="INFO"
)
sdf = app.dataframe(source=source).print(metadata=True)

if __name__ == "__main__":
    app.run()
```

<a id="quixstreams.sources.community.pubsub.pubsub.PubSubSource.__init__"></a>

#### PubSubSource.\_\_init\_\_

```python
def __init__(project_id: str,
             topic_id: str,
             subscription_id: str,
             service_account_json: Optional[str] = None,
             commit_every: int = 100,
             commit_interval: float = 5.0,
             create_subscription: bool = False,
             enable_message_ordering: bool = False,
             shutdown_timeout: float = 10.0,
             on_client_connect_success: Optional[
                 ClientConnectSuccessCallback] = None,
             on_client_connect_failure: Optional[
                 ClientConnectFailureCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/pubsub/pubsub.py#L59)

**Arguments**:

- `project_id`: a Google Cloud project ID.
- `topic_id`: a Pub/Sub topic ID (NOT the full path).
- `subscription_id`: a Pub/Sub subscription ID (NOT the full path).
- `service_account_json`: a Google Cloud Credentials JSON as a string
Can instead use environment variables (which have different behavior):
- "GOOGLE_APPLICATION_CREDENTIALS" set to a JSON filepath i.e. /x/y/z.json
- "PUBSUB_EMULATOR_HOST" set to a URL if using an emulated Pub/Sub
- `commit_every`: max records allowed to be processed before committing.
- `commit_interval`: max allowed elapsed time between commits.
- `create_subscription`: whether to attempt to create a subscription at
startup; if it already exists, it instead logs its details (DEBUG level).
- `enable_message_ordering`: When creating a Pub/Sub subscription, whether
to allow message ordering. NOTE: does NOT affect existing subscriptions!
- `shutdown_timeout`: How long to wait for a graceful shutdown of the source.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.community.influxdb3.influxdb3"></a>

## quixstreams.sources.community.influxdb3.influxdb3

<a id="quixstreams.sources.community.influxdb3.influxdb3.InfluxDB3Source"></a>

### InfluxDB3Source

```python
class InfluxDB3Source(Source)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/influxdb3/influxdb3.py#L79)

InfluxDB3Source extracts data from a specified set of measurements in a
  database (or all available ones if none are specified).

It processes measurements sequentially by gathering/producing a tumbling
  "time_delta"-sized window of data, starting from 'start_date' and eventually
  stopping at 'end_date', completing that measurement.

It then starts the next measurement, continuing until all are complete.

If no 'end_date' is provided, it will run indefinitely for a single
  measurement (which means no other measurements will be processed!).

<a id="quixstreams.sources.community.influxdb3.influxdb3.InfluxDB3Source.__init__"></a>

#### InfluxDB3Source.\_\_init\_\_

```python
def __init__(
    host: str,
    token: str,
    organization_id: str,
    database: str,
    key_setter: Optional[Callable[[object], object]] = None,
    timestamp_setter: Optional[Callable[[object], int]] = None,
    start_date: datetime = datetime.now(tz=timezone.utc),
    end_date: Optional[datetime] = None,
    measurements: Optional[Union[str, list[str]]] = None,
    measurement_column_name: str = "_measurement_name",
    sql_query: Optional[str] = None,
    time_delta: str = "5m",
    delay: float = 0,
    max_retries: int = 5,
    name: Optional[str] = None,
    shutdown_timeout: float = 10,
    on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
    on_client_connect_failure: Optional[ClientConnectFailureCallback] = None
) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/community/influxdb3/influxdb3.py#L94)

**Arguments**:

- `host`: Host URL of the InfluxDB instance.
- `token`: Authentication token for InfluxDB.
- `organization_id`: Organization name in InfluxDB.
- `database`: Database name in InfluxDB.
- `key_setter`: sets the kafka message key for a measurement record.
By default, will set the key to the measurement's name.
- `timestamp_setter`: sets the kafka message timestamp for a measurement record.
By default, the timestamp will be the Kafka default (Kafka produce time).
- `start_date`: The start datetime for querying InfluxDB. Uses current time by default.
- `end_date`: The end datetime for querying InfluxDB.
If none provided, runs indefinitely for a single measurement.
- `measurements`: The measurements to query. If None, all measurements will be processed.
- `measurement_column_name`: The column name used for appending the measurement name to the record.
- `sql_query`: Custom SQL query for retrieving data.
Query expects a `{start_time}`, `{end_time}`, and `{measurement_name}` for later formatting.
If provided, it overrides the default window-query logic.
- `time_delta`: Time interval for batching queries, e.g., "5m" for 5 minutes.
- `delay`: An optional delay between producing batches.
- `name`: A unique name for the Source, used as part of the topic name.
- `shutdown_timeout`: Time in seconds to wait for graceful shutdown.
- `max_retries`: Maximum number of retries for querying or producing.
Note that consecutive retries have a multiplicative backoff.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.community.influxdb3"></a>

## quixstreams.sources.community.influxdb3

<a id="quixstreams.sources.base"></a>

## quixstreams.sources.base

<a id="quixstreams.sources.base.exceptions"></a>

## quixstreams.sources.base.exceptions

<a id="quixstreams.sources.base.exceptions.SourceException"></a>

### SourceException

```python
class SourceException(Exception)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/exceptions.py#L9)

Raised in the parent process when a source finish with an exception

<a id="quixstreams.sources.base.source"></a>

## quixstreams.sources.base.source

<a id="quixstreams.sources.base.source.BaseSource"></a>

### BaseSource

```python
class BaseSource(ABC)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L28)

This is the base class for all sources.

Sources are executed in a sub-process of the main application.

To create your own source you need to implement:

* `start`
* `stop`
* `default_topic`

`BaseSource` is the most basic interface, and the framework expects every
source to implement it.
Use `Source` to benefit from a base implementation.

You can connect a source to a StreamingDataframe using the Application.

Example snippet:

```python
class RandomNumbersSource(BaseSource):
def __init__(self):
    super().__init__()
    self._running = False

def start(self):
    self._running = True

    while self._running:
        number = random.randint(0, 100)
        serialized = self._producer_topic.serialize(value=number)
        self._producer.produce(
            topic=self._producer_topic.name,
            key=serialized.key,
            value=serialized.value,
        )

def stop(self):
    self._running = False

def default_topic(self) -> Topic:
    return Topic(
        name="topic-name",
        value_deserializer="json",
        value_serializer="json",
    )


def main():
    app = Application(broker_address="localhost:9092")
    source = RandomNumbersSource()

    sdf = app.dataframe(source=source)
    sdf.print(metadata=True)

    app.run()


if __name__ == "__main__":
    main()
```

<a id="quixstreams.sources.base.source.BaseSource.configure"></a>

#### BaseSource.configure

```python
def configure(topic: Topic, producer: InternalProducer, **kwargs) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L116)

This method is triggered before the source is started.

It configures the source's Kafka producer, the topic it will produce to and optional dependencies.

<a id="quixstreams.sources.base.source.BaseSource.setup"></a>

#### BaseSource.setup

```python
def setup()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L125)

When applicable, set up the client here along with any validation to affirm a
valid/successful authentication/connection.

<a id="quixstreams.sources.base.source.BaseSource.start"></a>

#### BaseSource.start

```python
@abstractmethod
def start() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L145)

This method is triggered in the subprocess when the source is started.

The subprocess will run as long as the start method executes.
Use it to fetch data and produce it to Kafka.

<a id="quixstreams.sources.base.source.BaseSource.stop"></a>

#### BaseSource.stop

```python
@abstractmethod
def stop() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L154)

This method is triggered when the application is shutting down.

The source must ensure that the `run` method is completed soon.

<a id="quixstreams.sources.base.source.BaseSource.default_topic"></a>

#### BaseSource.default\_topic

```python
@abstractmethod
def default_topic() -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L162)

This method is triggered when the topic is not provided to the source.

The source must return a default topic configuration.

Note: if the default topic is used, the Application will prefix its name with "source__".

<a id="quixstreams.sources.base.source.Source"></a>

### Source

```python
class Source(BaseSource)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L172)

A base class for custom Sources that provides a basic implementation of `BaseSource`
interface.
It is recommended to interface to create custom sources.

Subclass it and implement the `run` method to fetch data and produce it to Kafka.

**Example**:

  
```python
import random
import time

from quixstreams import Application
from quixstreams.sources import Source


class RandomNumbersSource(Source):
    def run(self):
        while self.running:
            number = random.randint(0, 100)
            serialized = self._producer_topic.serialize(value=number)
            self.produce(key=str(number), value=serialized.value)
            time.sleep(0.5)


def main():
    app = Application(broker_address="localhost:9092")
    source = RandomNumbersSource(name="random-source")

    sdf = app.dataframe(source=source)
    sdf.print(metadata=True)

    app.run()


if __name__ == "__main__":
    main()
```
  
  
  Helper methods and properties:
  
  * `serialize()`
  * `produce()`
  * `flush()`
  * `running`

<a id="quixstreams.sources.base.source.Source.__init__"></a>

#### Source.\_\_init\_\_

```python
def __init__(
    name: str,
    shutdown_timeout: float = 10,
    on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
    on_client_connect_failure: Optional[ClientConnectFailureCallback] = None
) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L222)

**Arguments**:

- `name`: The source unique name. It is used to generate the topic configuration.
- `shutdown_timeout`: Time in second the application waits for the source to gracefully shutdown.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.base.source.Source.running"></a>

#### Source.running

```python
@property
def running() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L251)

Property indicating if the source is running.

The `stop` method will set it to `False`. Use it to stop the source gracefully.

<a id="quixstreams.sources.base.source.Source.cleanup"></a>

#### Source.cleanup

```python
def cleanup(failed: bool) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L259)

This method is triggered once the `run` method completes.

Use it to clean up the resources and shut down the source gracefully.

It flushes the producer when `_run` completes successfully.

<a id="quixstreams.sources.base.source.Source.stop"></a>

#### Source.stop

```python
def stop() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L270)

This method is triggered when the application is shutting down.

It sets the `running` property to `False`.

<a id="quixstreams.sources.base.source.Source.start"></a>

#### Source.start

```python
def start() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L278)

This method is triggered in the subprocess when the source is started.

It marks the source as running, execute it's run method and ensure cleanup happens.

<a id="quixstreams.sources.base.source.Source.run"></a>

#### Source.run

```python
@abstractmethod
def run()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L295)

This method is triggered in the subprocess when the source is started.

The subprocess will run as long as the run method executes.
Use it to fetch data and produce it to Kafka.

<a id="quixstreams.sources.base.source.Source.serialize"></a>

#### Source.serialize

```python
def serialize(key: Optional[object] = None,
              value: Optional[object] = None,
              headers: Optional[Headers] = None,
              timestamp_ms: Optional[int] = None) -> KafkaMessage
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L303)

Serialize data to bytes using the producer topic serializers and return a `quixstreams.models.messages.KafkaMessage`.

**Returns**:

`quixstreams.models.messages.KafkaMessage`

<a id="quixstreams.sources.base.source.Source.produce"></a>

#### Source.produce

```python
def produce(value: Optional[Union[str, bytes]] = None,
            key: Optional[Union[str, bytes]] = None,
            headers: Optional[Headers] = None,
            partition: Optional[int] = None,
            timestamp: Optional[int] = None,
            poll_timeout: float = PRODUCER_POLL_TIMEOUT,
            buffer_error_max_tries: int = PRODUCER_ON_ERROR_RETRIES) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L319)

Produce a message to the configured source topic in Kafka.

<a id="quixstreams.sources.base.source.Source.flush"></a>

#### Source.flush

```python
def flush(timeout: Optional[float] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L344)

This method flush the producer.

It ensures all messages are successfully delivered to Kafka.

**Arguments**:

- `timeout` (`float`): time to attempt flushing (seconds).
None use producer default or -1 is infinite. Default: None

**Raises**:

- `CheckpointProducerTimeout`: if any message fails to produce before the timeout

<a id="quixstreams.sources.base.source.Source.default_topic"></a>

#### Source.default\_topic

```python
def default_topic() -> Topic
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L362)

Return a default topic matching the source name.

The default topic will not be used if the topic has already been provided to the source.

Note: if the default topic is used, the Application will prefix its name with "source__".

**Returns**:

`quixstreams.models.topics.Topic`

<a id="quixstreams.sources.base.source.StatefulSource"></a>

### StatefulSource

```python
class StatefulSource(Source)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L381)

A `Source` class for custom Sources that need a state.

Subclasses are responsible for flushing, by calling `flush`, at reasonable intervals.

**Example**:

  
```python
import random
import time

from quixstreams import Application
from quixstreams.sources import StatefulSource


class RandomNumbersSource(StatefulSource):
    def run(self):

        i = 0
        while self.running:
            previous = self.state.get("number", 0)
            current = random.randint(0, 100)
            self.state.set("number", current)

            serialized = self._producer_topic.serialize(value=current + previous)
            self.produce(key=str(current), value=serialized.value)
            time.sleep(0.5)

            # flush the state every 10 messages
            i += 1
            if i % 10 == 0:
                self.flush()


def main():
    app = Application(broker_address="localhost:9092")
    source = RandomNumbersSource(name="random-source")

    sdf = app.dataframe(source=source)
    sdf.print(metadata=True)

    app.run()


if __name__ == "__main__":
    main()
```

<a id="quixstreams.sources.base.source.StatefulSource.__init__"></a>

#### StatefulSource.\_\_init\_\_

```python
def __init__(
    name: str,
    shutdown_timeout: float = 10,
    on_client_connect_success: Optional[ClientConnectSuccessCallback] = None,
    on_client_connect_failure: Optional[ClientConnectFailureCallback] = None
) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L431)

**Arguments**:

- `name`: The source unique name. It is used to generate the topic configuration.
- `shutdown_timeout`: Time in second the application waits for the source to gracefully shutdown.
- `on_client_connect_success`: An optional callback made after successful
client authentication, primarily for additional logging.
- `on_client_connect_failure`: An optional callback made after failed
client authentication (which should raise an Exception).
Callback should accept the raised Exception as an argument.
Callback must resolve (or propagate/re-raise) the Exception.

<a id="quixstreams.sources.base.source.StatefulSource.configure"></a>

#### StatefulSource.configure

```python
def configure(topic: Topic,
              producer: InternalProducer,
              *,
              store_partition: Optional[StorePartition] = None,
              **kwargs) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L458)

This method is triggered before the source is started.

It configures the source's Kafka producer, the topic it will produce to and the store partition.

<a id="quixstreams.sources.base.source.StatefulSource.store_partitions_count"></a>

#### StatefulSource.store\_partitions\_count

```python
@property
def store_partitions_count() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L477)

Count of store partitions.

Used to configure the number of partition in the changelog topic.

<a id="quixstreams.sources.base.source.StatefulSource.assigned_store_partition"></a>

#### StatefulSource.assigned\_store\_partition

```python
@property
def assigned_store_partition() -> int
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L486)

The store partition assigned to this instance

<a id="quixstreams.sources.base.source.StatefulSource.store_name"></a>

#### StatefulSource.store\_name

```python
@property
def store_name() -> str
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L493)

The source store name

<a id="quixstreams.sources.base.source.StatefulSource.state"></a>

#### StatefulSource.state

```python
@property
def state() -> State
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L500)

Access the `State` of the source.

The `State` lifecycle is tied to the store transaction. A transaction is only valid until the next `.flush()` call. If no valid transaction exist, a new transaction is created.

Important: after each `.flush()` call, a previously returned instance is invalidated and cannot be used. The property must be called again.

<a id="quixstreams.sources.base.source.StatefulSource.flush"></a>

#### StatefulSource.flush

```python
def flush(timeout: Optional[float] = None) -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/source.py#L519)

This method commit the state and flush the producer.

It ensures the state is published to the changelog topic and all messages are successfully delivered to Kafka.

**Arguments**:

- `timeout` (`float`): time to attempt flushing (seconds).
None use producer default or -1 is infinite. Default: None

**Raises**:

- `CheckpointProducerTimeout`: if any message fails to produce before the timeout

<a id="quixstreams.sources.base.manager"></a>

## quixstreams.sources.base.manager

<a id="quixstreams.sources.base.manager.SourceProcess"></a>

### SourceProcess

```python
class SourceProcess(process)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/manager.py#L31)

An implementation of the Source subprocess.

It manages a source and its subprocess, handles the communication between the child and parent processes,
lifecycle, and error handling.

Some methods are designed to be used from the parent process, and others from the child process.

<a id="quixstreams.sources.base.manager.SourceProcess.run"></a>

#### SourceProcess.run

```python
def run() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/manager.py#L83)

An entrypoint of the child process.

Responsible for:
    * Configuring the signal handlers to handle shutdown properly
    * Execution of the source `run` method
    * Reporting the source exceptions to the parent process

<a id="quixstreams.sources.base.manager.SourceProcess.raise_for_error"></a>

#### SourceProcess.raise\_for\_error

```python
def raise_for_error() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/manager.py#L206)

Raise a `quixstreams.sources.manager.SourceException`
if the child process was terminated with an exception.

<a id="quixstreams.sources.base.manager.SourceProcess.stop"></a>

#### SourceProcess.stop

```python
def stop()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/manager.py#L230)

Handle shutdown of the source and its subprocess.

First, it tries to shut down gracefully by sending a SIGTERM and waiting up to
`source.shutdown_timeout` seconds for the process to exit. If the process
is still alive, it will kill it with a SIGKILL.

<a id="quixstreams.sources.base.manager.SourceManager"></a>

### SourceManager

```python
class SourceManager()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/manager.py#L253)

Class managing the sources registered with the app

Sources run in their separate process pay attention about cross-process communication

<a id="quixstreams.sources.base.manager.SourceManager.register"></a>

#### SourceManager.register

```python
def register(source: BaseSource,
             topic,
             producer,
             consumer,
             topic_manager,
             broker_availability_timeout: float = 0) -> SourceProcess
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/manager.py#L263)

Register a new source in the manager.

Each source need to already be configured, can't reuse a topic and must be unique

<a id="quixstreams.sources.base.manager.SourceManager.raise_for_error"></a>

#### SourceManager.raise\_for\_error

```python
def raise_for_error() -> None
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/manager.py#L316)

Raise an exception if any process has stopped with an exception

<a id="quixstreams.sources.base.manager.SourceManager.is_alive"></a>

#### SourceManager.is\_alive

```python
def is_alive() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/sources/base/manager.py#L323)

Check if any process is alive

**Returns**:

True if at least one process is alive

<a id="quixstreams.sources.base.multiprocessing"></a>

## quixstreams.sources.base.multiprocessing

<a id="quixstreams.checkpointing.checkpoint"></a>

## quixstreams.checkpointing.checkpoint

<a id="quixstreams.checkpointing.checkpoint.BaseCheckpoint"></a>

### BaseCheckpoint

```python
class BaseCheckpoint()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/checkpoint.py#L151)

Base class to keep track of state updates and consumer offsets and to checkpoint these
updates on schedule.

Two implementations exist:
    * one for checkpointing the Application in quixstreams/checkpoint/checkpoint.py
    * one for checkpointing the kafka source in quixstreams/sources/kafka/checkpoint.py

<a id="quixstreams.checkpointing.checkpoint.BaseCheckpoint.expired"></a>

#### BaseCheckpoint.expired

```python
def expired() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/checkpoint.py#L182)

Returns `True` if checkpoint deadline has expired OR
if the total number of processed offsets exceeded the "commit_every" limit
when it's defined.

<a id="quixstreams.checkpointing.checkpoint.BaseCheckpoint.store_offset"></a>

#### BaseCheckpoint.store\_offset

```python
def store_offset(topic: str, partition: int, offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/checkpoint.py#L197)

Store the offset of the processed message to the checkpoint.

**Arguments**:

- `topic`: topic name
- `partition`: partition number
- `offset`: message offset

<a id="quixstreams.checkpointing.checkpoint.BaseCheckpoint.close"></a>

#### BaseCheckpoint.close

```python
@abstractmethod
def close()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/checkpoint.py#L226)

Perform cleanup (when the checkpoint is empty) instead of committing.

Needed for exactly-once, as Kafka transactions are timeboxed.

<a id="quixstreams.checkpointing.checkpoint.BaseCheckpoint.commit"></a>

#### BaseCheckpoint.commit

```python
@abstractmethod
def commit()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/checkpoint.py#L234)

Commit the checkpoint.

<a id="quixstreams.checkpointing.checkpoint.Checkpoint"></a>

### Checkpoint

```python
class Checkpoint(BaseCheckpoint)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/checkpoint.py#L241)

Checkpoint implementation used by the application

<a id="quixstreams.checkpointing.checkpoint.Checkpoint.get_store_transaction"></a>

#### Checkpoint.get\_store\_transaction

```python
def get_store_transaction(
        stream_id: str,
        partition: int,
        store_name: str = DEFAULT_STATE_STORE_NAME) -> PartitionTransaction
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/checkpoint.py#L292)

Get a PartitionTransaction for the given store, topic and partition.

It will return already started transaction if there's one.

**Arguments**:

- `stream_id`: stream id
- `partition`: partition number
- `store_name`: store name

**Returns**:

instance of `PartitionTransaction`

<a id="quixstreams.checkpointing.checkpoint.Checkpoint.close"></a>

#### Checkpoint.close

```python
def close(*, revoking: bool = False)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/checkpoint.py#L317)

Perform cleanup (when the checkpoint is empty) instead of committing.

Needed for exactly-once, as Kafka transactions are timeboxed. Delegates
to the shared abort; on this empty-checkpoint path the transaction holds
no messages, so a healthy abort is a fast EndTxn.

**Arguments**:

- `revoking`: set to ``True`` when closing as part of a partition
revoke (rebalance handover) so the abort stays bounded by the revoke
budget and cannot block the rebalance callback; ``False`` (idle /
normal close) bounds it by ``_IDLE_ABORT_TIMEOUT`` instead, long
enough to ride out a transient coordinator blip. See
``_abort_transaction_if_eos``.

<a id="quixstreams.checkpointing.checkpoint.Checkpoint.commit"></a>

#### Checkpoint.commit

```python
def commit(*, revoking: bool = False)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/checkpoint.py#L337)

Commit the checkpoint.

This method will:
 1. Flush the registered sinks if any
 2. Produce the changelogs for each state store
 3. Flush the producer to ensure everything is delivered.
 4. Commit topic offsets.
 5. Flush each state store partition to the disk.

**Arguments**:

- `revoking`: set to `True` when committing as part of a partition
revoke (rebalance handover). Enables "fast revoke": the local state
flush (step 5) is skipped for stores that have a changelog, since
the changelog already holds the delta and the new owner will replay
it. This releases the RocksDB lock much sooner. Stores without a
changelog are always flushed to avoid state loss.

It also arms a single per-callback wall-clock budget (``deadline``)
derived from ``revoke_flush_timeout`` and shared by every Kafka op on
this path -- sink flush, producer flush, transaction abort, and
transaction commit -- so their *combined* time is bounded by one
budget rather than a multiple of it (which could itself exceed
``max.poll.interval.ms``). ``None`` off the revoke path leaves every
op with its legacy unbounded/normal behavior.

<a id="quixstreams.checkpointing"></a>

## quixstreams.checkpointing

<a id="quixstreams.checkpointing.exceptions"></a>

## quixstreams.checkpointing.exceptions

<a id="quixstreams.checkpointing.deadline"></a>

## quixstreams.checkpointing.deadline

<a id="quixstreams.checkpointing.deadline.Deadline"></a>

### Deadline

```python
class Deadline()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/deadline.py#L7)

A single per-callback monotonic wall-clock budget shared by every Kafka op
on the revoke path (sink flush, producer flush, transaction abort, and
transaction commit) so their *combined* time is bounded by one budget rather
than a multiple of it: each op consumes the *remaining* budget via
:meth:`remaining`.

Modeled on ``quixstreams.state.rocksdb.OpenDeadline`` (the per-assign
open budget), but kept in the ``checkpointing`` package because the revoke
budget is a checkpointing concern shared by both the ``Application`` and the
``KafkaReplicatorSource`` checkpoints. Uses a monotonic clock so it is immune
to wall-clock changes.

An "unbounded" budget is represented by ``None`` (see :meth:`from_timeout`):
off the revoke path every op keeps its legacy blocking behavior.

<a id="quixstreams.checkpointing.deadline.Deadline.from_timeout"></a>

#### Deadline.from\_timeout

```python
@classmethod
def from_timeout(cls, timeout: Optional[float]) -> Optional["Deadline"]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/deadline.py#L31)

Build a ``Deadline`` that expires ``timeout`` seconds from now, or return
``None`` (an unbounded budget) when ``timeout`` is ``None`` or negative
(the ``-1.0`` librdkafka "infinite" sentinel).

<a id="quixstreams.checkpointing.deadline.Deadline.remaining"></a>

#### Deadline.remaining

```python
def remaining() -> float
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/deadline.py#L41)

Seconds left until the deadline, clamped to ``>= 0``.

<a id="quixstreams.checkpointing.deadline.Deadline.expired"></a>

#### Deadline.expired

```python
def expired() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/checkpointing/deadline.py#L45)

``True`` once the deadline has passed.

<a id="quixstreams.internal_consumer"></a>

## quixstreams.internal\_consumer

<a id="quixstreams.internal_consumer.consumer"></a>

## quixstreams.internal\_consumer.consumer

<a id="quixstreams.internal_consumer.consumer.InternalConsumer"></a>

### InternalConsumer

```python
class InternalConsumer(BaseConsumer)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/consumer.py#L40)

<a id="quixstreams.internal_consumer.consumer.InternalConsumer.__init__"></a>

#### InternalConsumer.\_\_init\_\_

```python
def __init__(broker_address: Union[str, ConnectionConfig],
             consumer_group: str,
             auto_offset_reset: AutoOffsetReset,
             auto_commit_enable: bool = True,
             on_commit: Optional[Callable[
                 [Optional[KafkaError], list[TopicPartition]], None]] = None,
             extra_config: Optional[dict] = None,
             on_error: Optional[ConsumerErrorCallback] = None,
             max_partition_buffer_size: int = 10000)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/consumer.py#L43)

A consumer class that is capable of deserializing Kafka messages to Rows

according to the Topics deserialization settings.

It overrides `.subscribe()` method of Consumer class to accept `Topic`
objects instead of strings.

**Arguments**:

- `broker_address`: Connection settings for Kafka.
Accepts string with Kafka broker host and port formatted as `<host>:<port>`,
or a ConnectionConfig object if authentication is required.
- `consumer_group`: Kafka consumer group.
Passed as `group.id` to `confluent_kafka.Consumer`
- `auto_offset_reset`: Consumer `auto.offset.reset` setting.
Available values:
- "earliest" - automatically reset the offset to the smallest offset
- "latest" - automatically reset the offset to the largest offset
- `auto_commit_enable`: If true, periodically commit offset of
the last message handed to the application. Default - `True`.
- `on_commit`: Offset commit result propagation callback.
Passed as "offset_commit_cb" to `confluent_kafka.Consumer`.
- `extra_config`: A dictionary with additional options that
will be passed to `confluent_kafka.Consumer` as is.
Note: values passed as arguments override values in `extra_config`.
- `on_error`: a callback triggered when InternalConsumer fails
to get and deserialize a new message.
If consumer fails and the callback returns `True`, the exception
will be logged but not propagated.
The default callback logs an exception and returns `False`.
- `max_partition_buffer_size`: the maximum number of messages to buffer per topic partition to consider it full.
The buffering is used to consume messages in-order between different topics.
Note that the actual number of buffered messages can be higher
Default - `10000`.

<a id="quixstreams.internal_consumer.consumer.InternalConsumer.subscribe"></a>

#### InternalConsumer.subscribe

```python
def subscribe(topics: list[Topic],
              on_assign: Optional[RebalancingCallback] = None,
              on_revoke: Optional[RebalancingCallback] = None,
              on_lost: Optional[RebalancingCallback] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/consumer.py#L106)

Set subscription to supplied list of topics.

This replaces a previous subscription.

This method also updates the internal mapping with topics that is used
to deserialize messages to Rows.

**Arguments**:

- `topics`: list of `Topic` instances to subscribe to.
- `on_assign` (`callable`): callback to provide handling of customized offsets
on completion of a successful partition re-assignment.
- `on_revoke` (`callable`): callback to provide handling of offset commits to
a customized store on the start of a rebalance operation.
- `on_lost` (`callable`): callback to provide handling in the case the partition
assignment has been lost. Partitions that have been lost may already be
owned by other members in the group and therefore committing offsets,
for example, may fail.

<a id="quixstreams.internal_consumer.consumer.InternalConsumer.poll_row"></a>

#### InternalConsumer.poll\_row

```python
def poll_row(timeout: Optional[float] = None,
             buffered: bool = False) -> Union[Row, list[Row], None]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/consumer.py#L225)

Consumes a single message and deserialize it to Row or a list of Rows.

The message is deserialized according to the corresponding Topic.
If deserializer raises `IgnoreValue` exception, this method will return None.
If Kafka returns an error, it will be raised as exception.

**Arguments**:

- `timeout`: poll timeout seconds
- `buffered`: when `True`, the consumer will read messages in batches and buffer them for the timestamp-order processing
across multiple topic partitions with the same number.
Normally, it should be True if the application uses joins or concatenates topics.
Note: buffered and non-buffered calls should not be mixed within the same application.
Default - `False`.

**Returns**:

single Row, list of Rows or None

<a id="quixstreams.internal_consumer.consumer.InternalConsumer.trigger_backpressure"></a>

#### InternalConsumer.trigger\_backpressure

```python
def trigger_backpressure(offsets_to_seek: dict[tuple[str, int], int],
                         resume_after: float)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/consumer.py#L275)

Pause all partitions for the certain period of time and seek the partitions
provided in the `offsets_to_seek` dict.

This method is supposed to be called in case of backpressure from Sinks.

<a id="quixstreams.internal_consumer.consumer.InternalConsumer.resume_backpressured"></a>

#### InternalConsumer.resume\_backpressured

```python
def resume_backpressured()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/consumer.py#L324)

Resume consuming from assigned data partitions after the wait period has elapsed.

<a id="quixstreams.internal_consumer.buffering"></a>

## quixstreams.internal\_consumer.buffering

<a id="quixstreams.internal_consumer.buffering.Idleness"></a>

### Idleness

```python
class Idleness(enum.Enum)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L18)

<a id="quixstreams.internal_consumer.buffering.Idleness.IDLE"></a>

#### IDLE

The partition is idle and has no new messages to be consumed

<a id="quixstreams.internal_consumer.buffering.Idleness.ACTIVE"></a>

#### ACTIVE

The partition has more messages to be consumed

<a id="quixstreams.internal_consumer.buffering.Idleness.UNKNOWN"></a>

#### UNKNOWN

The idleness is unknown

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer"></a>

### PartitionBuffer

```python
class PartitionBuffer()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L24)

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.__init__"></a>

#### PartitionBuffer.\_\_init\_\_

```python
def __init__(partition: int, topic: str, max_size: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L25)

A buffer that holds data for a single topic partition.

**Arguments**:

- `partition`: partition number.
- `topic`: topic name.
- `max_size`: the maximum size of the buffer when the buffer is considered full.
It is a soft limit, and it may be exceeded in some cases

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.set_high_watermark"></a>

#### PartitionBuffer.set\_high\_watermark

```python
def set_high_watermark(offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L48)

Set high watermark offset of topic partition.

**Arguments**:

- `offset`: high watermark offset.

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.set_position"></a>

#### PartitionBuffer.set\_position

```python
def set_position(offset: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L56)

Set the current consumer position for this topic partition.

The position is the next offset to be returned by the Kafka consumer.

**Arguments**:

- `offset`: the current consumer position.

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.idleness"></a>

#### PartitionBuffer.idleness

```python
def idleness() -> Idleness
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L67)

Check if the partition is idle or has more data to be consumed from the broker.

**Returns**:

- `True` when the max offset+1 equals to the high watermark
- `False` when the max offset is below the high watermark
- `None` when the watermark is not known yet.

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.append"></a>

#### PartitionBuffer.append

```python
def append(message: SuccessfulConfluentKafkaMessageProto)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L85)

Append a new Kafka message to the buffer.

The message is supposed to have `.error()` to be `None`.

**Arguments**:

- `message`: a successful Kafka message.

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.popleft"></a>

#### PartitionBuffer.popleft

```python
def popleft() -> Optional[SuccessfulConfluentKafkaMessageProto]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L102)

Pop the message from the start of the buffer.

**Returns**:

`None` if the buffer is empty, otherwise a Kafka message

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.empty"></a>

#### PartitionBuffer.empty

```python
def empty() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L129)

Check if the buffer is empty

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.full"></a>

#### PartitionBuffer.full

```python
def full() -> bool
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L135)

Check if the buffer is full

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.pause"></a>

#### PartitionBuffer.pause

```python
def pause()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L145)

Mark the buffer as paused

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.resume"></a>

#### PartitionBuffer.resume

```python
def resume()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L151)

Mark the buffer as resumed

<a id="quixstreams.internal_consumer.buffering.PartitionBuffer.clear"></a>

#### PartitionBuffer.clear

```python
def clear()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L157)

Clear the buffer and reset its state.

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup"></a>

### PartitionBufferGroup

```python
class PartitionBufferGroup()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L168)

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup.__init__"></a>

#### PartitionBufferGroup.\_\_init\_\_

```python
def __init__(partition: int, max_size: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L169)

A group of individual `PartitionBuffer`s by partition.

**Arguments**:

- `partition`: partition number.
- `max_size`: the maximum size of the underlying `PartitionBuffer`s.

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup.assign_partition"></a>

#### PartitionBufferGroup.assign\_partition

```python
def assign_partition(topic: str)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L185)

Add a new partition to the buffer group.

**Arguments**:

- `topic`: topic name.

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup.revoke_partition"></a>

#### PartitionBufferGroup.revoke\_partition

```python
def revoke_partition(topic: str)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L198)

Remove partition from the buffer group.

**Arguments**:

- `topic`: topic name.

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup.set_high_watermarks"></a>

#### PartitionBufferGroup.set\_high\_watermarks

```python
def set_high_watermarks(offsets: dict[str, int])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L206)

Set high watermarks for assigned partitions.

**Arguments**:

- `offsets`: a mapping of {<topic>: <offset>} with the high watermarks
for this group.

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup.set_positions"></a>

#### PartitionBufferGroup.set\_positions

```python
def set_positions(offsets: dict[str, int])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L217)

Set consumer positions for assigned partitions.

**Arguments**:

- `offsets`: a mapping of {<topic>: <offset>} with the current consumer
positions for this group.

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup.append"></a>

#### PartitionBufferGroup.append

```python
def append(message: SuccessfulConfluentKafkaMessageProto)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L228)

Add a new message to the buffer group.

**Arguments**:

- `message`: a successful Kafka message.

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup.pop"></a>

#### PartitionBufferGroup.pop

```python
def pop() -> Optional[SuccessfulConfluentKafkaMessageProto]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L238)

Pop a message from the partition buffer with the smallest next_timestamp
and return it.

How it works:

- When the group has multiple partitions assigned, it will pop the message
    from the partition with the smallest next timestamp.
- When there's only one partition in the group, it will pop a message
    from this partition buffer.

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup.pause_full"></a>

#### PartitionBufferGroup.pause\_full

```python
def pause_full() -> list[tuple[str, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L270)

Pause the full `PartitionBuffer`s and return them as a list of tuples.

If the group has only one topic partition, it will never be paused.

<a id="quixstreams.internal_consumer.buffering.PartitionBufferGroup.resume_empty"></a>

#### PartitionBufferGroup.resume\_empty

```python
def resume_empty() -> list[tuple[str, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L293)

Resume the empty `PartitionBuffer`s and return them as a list of tuples.

Only previously paused partitions are resumed.

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer"></a>

### InternalConsumerBuffer

```python
class InternalConsumerBuffer()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L320)

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.__init__"></a>

#### InternalConsumerBuffer.\_\_init\_\_

```python
def __init__(max_partition_buffer_size: int = 10000)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L321)

A buffer to align messages across different topics by timestamps and consume them

in-order across partitions.

Under the hood, this class groups buffered messages by partition and
provides API to get the message with the smallest timestamp across all assigned
topics with the same partition number.

**Note**: messages are not guaranteed to be in-order 100% of the time,
  and they can be consumed out-of-order when the producer sends new messages with a delay,
  and they arrive to the broker later.

How it works:

- The buffer gets partitions assigned.
- The Consumer feeds messages to the buffer along with the high watermarks for all
    assigned partitions.
- The Consumer calls `.pop()` to get the next message to be processed.
    If multiple partitions with the same number are assigned, the message will be
    popped from the partition with the smallest next timestamp, providing in-order reads.
- The Consumer calls `.pause_full()` and `.resume_empty()` methods to balance the reads
    across all partitions.

**Arguments**:

- `max_partition_buffer_size`: the maximum size of the individual topic partition
buffer when the buffer is considered full. It is a soft limit, and it may be exceeded
in some cases. When individual buffer exceeds this limit, its TP can be paused
to let other partitions to be consumed too.

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.assign_partitions"></a>

#### InternalConsumerBuffer.assign\_partitions

```python
def assign_partitions(topic_partitions: list[TopicPartition])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L353)

Assign new partitions to the buffer.

**Arguments**:

- `topic_partitions`: list of `confluent_kafka.TopicPartition`.

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.revoke_partitions"></a>

#### InternalConsumerBuffer.revoke\_partitions

```python
def revoke_partitions(topic_partitions: list[TopicPartition])
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L371)

Drop the partitions from the buffer.

**Arguments**:

- `topic_partitions`: list of `confluent_kafka.TopicPartition`.

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.feed"></a>

#### InternalConsumerBuffer.feed

```python
def feed(messages: Iterable[SuccessfulConfluentKafkaMessageProto],
         high_watermarks: dict[tuple[str, int], int],
         positions: Optional[dict[tuple[str, int], int]] = None)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L382)

Feed new batch of messages to the buffer.

**Arguments**:

- `messages`: an iterable with successful `confluent_kafka.Message` objects (`.error()` is expected to be None).
- `high_watermarks`: a dictionary with high watermarks for all assigned topic partitions.
- `positions`: a dictionary with current consumer positions for all assigned topic partitions.

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.pop"></a>

#### InternalConsumerBuffer.pop

```python
def pop() -> Optional[SuccessfulConfluentKafkaMessageProto]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L414)

Pop the next message from the buffer in the timestamp order.

**Returns**:

`None` if all the buffers are empty or if the

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.pause_full"></a>

#### InternalConsumerBuffer.pause\_full

```python
def pause_full() -> list[tuple[str, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L427)

Pause the full partition buffers and return them as a list.

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.resume_empty"></a>

#### InternalConsumerBuffer.resume\_empty

```python
def resume_empty() -> list[tuple[str, int]]
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L436)

Resume the empty partition buffers and return them as a list.

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.clear"></a>

#### InternalConsumerBuffer.clear

```python
def clear(topic: str, partition: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L445)

Clear the buffer for the given topic partition and keep it assigned.

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.resume_partition"></a>

#### InternalConsumerBuffer.resume\_partition

```python
def resume_partition(topic: str, partition: int)
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L453)

Clear the buffer's paused flag after its Kafka partition is resumed.

<a id="quixstreams.internal_consumer.buffering.InternalConsumerBuffer.close"></a>

#### InternalConsumerBuffer.close

```python
def close()
```

[[VIEW SOURCE]](https://github.com/quixio/quix-streams/blob/main/quixstreams/internal_consumer/buffering.py#L459)

Drop all partition buffers.

