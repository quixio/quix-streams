from unittest.mock import MagicMock

import pytest

from quixstreams.dataframe import DataFrameRegistry, StreamingDataFrame
from quixstreams.dataframe.exceptions import (
    GroupByDuplicate,
    StreamingDataFrameDuplicate,
)
from quixstreams.dataframe.repartition import Repartition
from quixstreams.models.topics import TopicConfig, TopicManager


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


def _dataframe(*topic_names, num_partitions=2, registry=None):
    topic_manager = _topic_manager(num_partitions)
    return StreamingDataFrame(
        *(topic_manager.topic(name) for name in topic_names),
        topic_manager=topic_manager,
        registry=registry or DataFrameRegistry(),
        processing_context=MagicMock(),
    )


def test_group_by_names_repartition_after_source_topics_by_default():
    grouped = _dataframe("orders", "refunds").group_by("customer")

    assert [topic.name for topic in grouped.topics] == [
        "repartition__group--orders--refunds--customer"
    ]
    assert grouped.stream_id == "repartition__group--orders--refunds--customer"


def test_group_by_repartition_name_is_independent_of_source_topics():
    two_sources = _dataframe("orders", "refunds").group_by(
        "customer", repartition=Repartition(name="by-customer")
    )
    three_sources = _dataframe("orders", "refunds", "returns").group_by(
        "customer", repartition=Repartition(name="by-customer")
    )

    assert [topic.name for topic in two_sources.topics] == [
        "repartition__group--by-customer"
    ]
    assert [topic.name for topic in three_sources.topics] == [
        "repartition__group--by-customer"
    ]
    assert two_sources.stream_id == three_sources.stream_id
    assert three_sources.stream_id == "repartition__group--by-customer"


def test_named_group_keeps_one_offset_source_even_with_one_partition():
    for names in [("orders", "refunds"), ("orders",)]:
        registry = DataFrameRegistry()
        grouped = _dataframe(*names, num_partitions=1, registry=registry).group_by(
            "customer", repartition=Repartition(name="by-customer")
        )
        assert grouped.stream_id == "repartition__group--by-customer"
        assert registry.get_topics_for_stream_id(grouped.stream_id) == [
            grouped.stream_id
        ]


def test_unnamed_single_partition_group_still_rekeys_locally():
    grouped = _dataframe("orders", num_partitions=1).group_by("customer")
    assert grouped.stream_id == "orders--groupby--customer"
    assert [topic.name for topic in grouped.topics] == ["orders"]


def test_group_by_repartition_name_names_a_callable_key():
    grouped = _dataframe("orders").group_by(
        lambda value: value["customer"], repartition=Repartition(name="by-customer")
    )

    assert grouped.stream_id == "repartition__group--by-customer"


def test_group_by_repartition_name_cannot_be_empty():
    with pytest.raises(ValueError, match="non-empty string"):
        _dataframe("orders").group_by("customer", repartition=Repartition(name=""))


def test_group_by_repartition_name_must_be_unique():
    for first, second in [(2, 2), (1, 2), (2, 1)]:
        registry = DataFrameRegistry()
        _dataframe("orders", num_partitions=first, registry=registry).group_by(
            "customer", repartition=Repartition(name="by-customer")
        )
        with pytest.raises(GroupByDuplicate, match="unique `Repartition.name`"):
            _dataframe("refunds", num_partitions=second, registry=registry).group_by(
                "store", repartition=Repartition(name="by-customer")
            )


def test_named_group_cannot_alias_the_single_partition_input():
    source = _dataframe("groupby--shared", num_partitions=1)
    grouped = source.group_by("id", repartition=Repartition(name="shared"))
    assert grouped.stream_id != source.stream_id
    assert [topic.name for topic in grouped.topics] == ["repartition__group--shared"]


def test_concat_and_named_group_cannot_share_a_stream_id():
    registry = DataFrameRegistry()
    sources = _dataframe("repartition__group", "shared", registry=registry)
    with pytest.raises(StreamingDataFrameDuplicate, match="already belongs"):
        sources.group_by("id", repartition=Repartition(name="shared"))
    assert sorted(registry.get_topics_for_stream_id(sources.stream_id)) == [
        "repartition__group",
        "shared",
    ]

    registry = DataFrameRegistry()
    grouped = _dataframe("orders", registry=registry).group_by(
        "id", repartition=Repartition(name="shared")
    )
    with pytest.raises(StreamingDataFrameDuplicate, match="already belongs"):
        _dataframe("repartition__group", "shared", registry=registry)
    assert registry.get_topics_for_stream_id(grouped.stream_id) == [grouped.stream_id]


def test_repartition_is_keyword_only_after_positional_serializers():
    grouped = _dataframe("orders").group_by(
        "customer",
        None,
        "json",
        "json",
        "json",
        "json",
        repartition=Repartition(name="by-customer"),
    )
    assert grouped.stream_id == "repartition__group--by-customer"
    with pytest.raises(TypeError):
        _dataframe("orders").group_by(
            "customer", None, "json", "json", "json", "json", "by-customer"
        )


def test_group_by_rejects_both_naming_options():
    for key in ("customer", lambda value: value["customer"]):
        with pytest.raises(ValueError, match='either "name" or "repartition"'):
            _dataframe("orders").group_by(
                key, name="label", repartition=Repartition(name="by-customer")
            )


def test_repartition_rejects_blank_names():
    with pytest.raises(ValueError, match="non-empty string"):
        Repartition(name="   ")
