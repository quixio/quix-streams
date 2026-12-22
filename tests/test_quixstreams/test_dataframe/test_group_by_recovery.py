from uuid import uuid4

import pytest

from quixstreams import Application
from quixstreams.dataframe.repartition import Repartition
from quixstreams.models import TopicConfig


@pytest.mark.parametrize("remove_input", [True, False])
def test_named_group_recovers_across_input_changes(
    kafka_container, tmp_path, remove_input
):
    group = uuid4().hex
    counts = []

    def count(value, state):
        current = state.get("count", 0) + 1
        state.set("count", current)
        counts.append(current)
        return value

    # A fresh directory forces the second run to recover from the changelog.
    for run, include_second in enumerate((remove_input, not remove_input)):
        app = Application(
            broker_address=kafka_container.broker_address,
            consumer_group=group,
            state_dir=str(tmp_path / str(run)),
            auto_offset_reset="earliest",
            commit_every=1,
            consumer_poll_timeout=0.2,
        )
        config = TopicConfig(num_partitions=1, replication_factor=1)
        source = app.topic(f"first-{group}", config=config)
        events = app.dataframe(source)
        if include_second:
            source = app.topic(f"second-{group}", config=config)
            events = events.concat(app.dataframe(source))

        events.group_by("id", repartition=Repartition(name="by-id")).apply(
            count, stateful=True
        )
        with app.get_producer() as producer:
            producer.produce(source.name, key=b"key", value=b'{"id":"site"}')
        app.run(timeout=20, count=1)
        assert counts == [1, 2][: run + 1]
