from confluent_kafka import KafkaError, KafkaException

from quixstreams.exceptions import QuixException


class BaseKafkaException(QuixException):
    def __init__(self, error: KafkaError):
        self.error = error

    @property
    def code(self) -> int:
        return self.error.code()

    @property
    def description(self):
        return self.error.str()

    def __str__(self):
        return (
            f"<{self.__class__.__name__} "
            f'code="{self.code}" '
            f'description="{self.description}">'
        )

    def __repr__(self):
        return str(self)


class KafkaConsumerException(BaseKafkaException): ...


class KafkaProducerDeliveryError(BaseKafkaException): ...


class InvalidProducerConfigError(QuixException): ...


class KafkaBrokerUnavailableError(QuixException): ...


class KafkaProducerFencedError(KafkaException):
    """
    Raised when the transactional producer is fenced by the broker.

    It is a ``confluent_kafka.KafkaException`` and ``args[0]`` is the original
    ``KafkaError``, so code that handles ``KafkaException`` works unchanged.
    """

    def __init__(self, error: KafkaError, message: str):
        super().__init__(error, message)

    def __str__(self) -> str:
        return self.args[1]
