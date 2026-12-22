from unittest.mock import MagicMock, patch

import pytest

from quixstreams import Application
from quixstreams.models.topics import TopicConfig, TopicManager
from quixstreams.models.topics.exceptions import TopicConfigurationMismatch


def _topic_manager(num_partitions):
    admin = MagicMock()
    admin.inspect_topics.side_effect = lambda topic_names, timeout: {
        name: TopicConfig(
            num_partitions=num_partitions,
            replication_factor=1,
            extra_config={"retention.ms": "1000", "retention.bytes": "-1"},
        )
        for name in topic_names
    }
    return TopicManager(topic_admin=admin, consumer_group="group")


@pytest.mark.parametrize(
    "first,second",
    [
        ("a--b", "a.b"),
        ("a.b", "a--b"),
        ("a__groupb", "ab"),
        ("ab", "a__groupb"),
    ],
)
def test_distinct_groups_cannot_share_a_normalized_changelog(first, second):
    manager = _topic_manager(2)
    app = Application(
        broker_address="localhost:9092",
        consumer_group="group",
        topic_manager=manager,
    )
    events = app.dataframe(app.topic("events"))
    left = events.group_by("id", name=first)
    right = events.group_by("id", name=second)
    assert left.stream_id != right.stream_id
    left.apply(lambda value, state: value, stateful=True)
    with pytest.raises(TopicConfigurationMismatch, match="already belongs"):
        right.apply(lambda value, state: value, stateful=True)
    assert len(manager.changelog_topics_list) == 1


def test_changelog_collision_is_rejected_before_broker_access():
    manager = _topic_manager(2)
    config = TopicConfig(num_partitions=2, replication_factor=1)
    manager.changelog_topic("repartition__group--a.b", "default", config)
    with patch.object(
        manager,
        "_get_or_create_broker_topic",
        wraps=manager._get_or_create_broker_topic,
    ) as fetch:
        with pytest.raises(TopicConfigurationMismatch, match="already belongs"):
            manager.changelog_topic("repartition__group--a--b", "default", config)
        fetch.assert_not_called()


def test_changelog_owner_can_register_again_but_broker_alias_is_rejected():
    manager = _topic_manager(2)
    config = TopicConfig(num_partitions=2, replication_factor=1)
    first = manager.changelog_topic("first", "default", config)
    assert manager.changelog_topic("first", "default", config).name == first.name
    with patch.object(manager, "_configure_topic", return_value=first):
        with pytest.raises(TopicConfigurationMismatch, match="already belongs"):
            manager.changelog_topic("second", "default", config)
