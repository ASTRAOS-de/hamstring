"""Value objects passed between Kafka consumers and producers."""

from dataclasses import dataclass, field

SERVER_MESSAGE_ID_HEADER = "hamstring-server-message-id"


@dataclass(frozen=True)
class ConsumedKafkaMessage:
    """Decoded Kafka record plus the source offset required for EoS."""

    key: str | None
    value: str | None
    topic: str
    partition: int
    offset: int
    raw_message: object | None = field(default=None, repr=False, compare=False)
    assignment_epoch: int | None = field(default=None, repr=False, compare=False)

    def header(self, name: str) -> bytes | None:
        if self.raw_message is not None:
            for key, value in self.raw_message.headers() or ():
                if key == name:
                    return value
        return None


@dataclass(frozen=True)
class KafkaProduceRecord:
    """One output record queued for a Kafka transaction."""

    topic: str
    data: str
    key: str | None = None
    headers: dict[str, str] | None = None
