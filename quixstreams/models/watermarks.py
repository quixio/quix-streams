import dataclasses
from typing import Any, Optional, Union

from quixstreams.utils.json import dumps, loads

__all__ = ("WATERMARK_HEADER", "WatermarkMarker", "is_watermark_marker")

# Kafka header that marks a record in a repartition topic as a watermark marker.
WATERMARK_HEADER = "__qx_watermark__"
_WATERMARK_HEADERS = [(WATERMARK_HEADER, b"1")]


@dataclasses.dataclass(frozen=True)
class WatermarkMarker:
    """
    A watermark of one upstream topic partition, written into every partition
    of a repartition topic next to the data it describes.

    The marker for an upstream partition is always produced after the records
    this partition has produced so far.
    Whoever reads the repartition partition in order reaches the marker only after
    these records, which makes it safe to act on.

    :param topic: name of the upstream topic.
    :param partition: number of the upstream partition.
    :param timestamp: the watermark in milliseconds, or `None` if the upstream
        partition has not read any record yet.
    :param idle: `True` if the upstream partition has nothing left to read.
        Idle partitions do not hold the downstream watermark back.
    """

    topic: str
    partition: int
    timestamp: Optional[int]
    idle: bool = False

    @property
    def headers(self) -> list[tuple[str, bytes]]:
        return _WATERMARK_HEADERS

    def dumps(self) -> bytes:
        return dumps(
            {
                "topic": self.topic,
                "partition": self.partition,
                "timestamp": self.timestamp,
                "idle": self.idle,
            }
        )

    @classmethod
    def loads(cls, value: Union[str, bytes]) -> "WatermarkMarker":
        data = loads(value)  # type: ignore[arg-type]
        return cls(
            topic=data["topic"],
            partition=data["partition"],
            timestamp=data["timestamp"],
            idle=bool(data.get("idle", False)),
        )


def is_watermark_marker(headers: Any) -> bool:
    """
    Check if the Kafka message headers belong to a watermark marker.

    :param headers: message headers as returned by `confluent_kafka.Message.headers()`.
    """
    if not headers:
        return False
    for header in headers:
        if header[0] == WATERMARK_HEADER:
            return True
    return False
