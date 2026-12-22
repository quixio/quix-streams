from dataclasses import dataclass


@dataclass(frozen=True)
class Repartition:
    """
    Configure the Kafka topic used by `StreamingDataFrame.group_by()`.

    :param name: Unique name within the consumer group. Quix adds the
        repartition prefix and consumer group, but omits the input topics.
        A topic is used even when there is only one partition.
    """

    name: str

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError("Repartition name must be a non-empty string")
