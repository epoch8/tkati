"""Shared producer interface, implemented by KafkaProducer and ClickhouseProducer."""

from abc import ABC, abstractmethod
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa

from tkati_core.settings import OutputSettings
from tkati_core.stats import PhaseStats

# The phases a producer decomposes its work into, in report order. Exported for
# the same reason as CONSUMER_PHASES: nodes splice them into their own phase
# tuple, so a rename here can't leave a node's column silently reading 0.00s.
PRODUCER_PHASES = ("producer/serialize", "producer/enqueue", "producer/deliver")


class Producer(ABC):
    """Base class for anything that can act as a producer target.

    Every method that takes `stats` attributes its time to the
    `PRODUCER_PHASES` — encoding rows into the wire format (`serialize`),
    handing the encoded messages to the client library (`enqueue`), and waiting
    for the sink to accept them (`deliver`). Implementations that cannot tell
    these apart should record all of it as `producer/deliver`.

    `tag` groups the messages of one produce call, or of several, so a caller
    can wait for exactly those with `wait_delivered(tag)`: the harness tags
    each input batch's output. None (or 0) leaves them untracked.
    """

    @abstractmethod
    def produce_arrow(
        self,
        data: pa.Table,
        stats: PhaseStats | None = None,
        tag: int | None = None,
    ) -> None: ...

    @abstractmethod
    def produce_pylist(
        self,
        rows: list[dict],
        stats: PhaseStats | None = None,
        tag: int | None = None,
    ) -> None: ...

    def produce_dlq(
        self,
        data: pa.Table,
        *,
        error: str,
        error_time: datetime,
        metadata: dict[str, Any],
    ) -> None:
        """Send rejected rows with their error, failure time and route.

        `error_time` is an aware datetime captured at the failed insertion.
        The default envelope keeps `event` and `metadata` nested, honoring
        the producer's Arrow/JSON format. Backends with a fixed DLQ schema
        can override this representation. The caller must flush the DLQ
        before committing the source batch.
        """
        self.produce_arrow(
            self._dlq_table(data, error=error, error_time=error_time, metadata=metadata)
        )

    @staticmethod
    def _dlq_table(
        data: pa.Table,
        *,
        error: str,
        error_time: datetime,
        metadata: dict[str, Any],
    ) -> pa.Table:
        timestamp = error_time.astimezone(UTC).isoformat(timespec="milliseconds")
        return pa.table(
            {
                # Preserve UInt64, timestamps and nested column types:
                # re-inferring them from data.to_pylist() can overflow.
                "event": data.to_struct_array(),
                "error": pa.array([error] * len(data), type=pa.string()),
                "time": pa.array(
                    [timestamp.replace("+00:00", "Z")] * len(data),
                    type=pa.string(),
                ),
                "metadata": pa.array([metadata] * len(data)),
            }
        )

    @abstractmethod
    def wait_delivered(self, tag: int, timeout: float | None = None) -> bool:
        """Wait until every message produced with `tag` is delivered.

        Returns True once they are (at once for a tag nothing was produced
        with), False if `timeout` seconds pass first; None waits as long as it
        takes, 0 only checks. Raises `DeliveryError` as soon as one of them
        has failed, e.g. because librdkafka gave up on it.

        An implementation whose produce calls return only once the sink has
        accepted the data, or raised, returns True straight away.
        """

    @abstractmethod
    def flush(self, stats: PhaseStats | None = None) -> None: ...

    @abstractmethod
    def close(self) -> None: ...


def build_producer(
    settings: OutputSettings,
    dlq_producer: Producer | None = None,
    dlq_metadata: dict[str, Any] | None = None,
) -> Producer:
    from tkati_core.clickhouse.producer import ClickhouseProducer
    from tkati_core.kafka.producer import KafkaProducer

    match settings:
        case _ if settings.type == "kafka":
            return KafkaProducer.from_output_settings(settings)
        case _ if settings.type == "clickhouse":
            return ClickhouseProducer.from_output_settings(
                settings=settings,
                dlq_producer=dlq_producer,
                dlq_metadata=dlq_metadata,
            )
        case _:
            raise ValueError(f"Unsupported output settings: {type(settings).__name__}")
