from datetime import UTC, datetime
from uuid import uuid4

import clickhouse_connect as ch
import clickhouse_connect.driver as ch_driver
import clickhouse_connect.driver.exceptions as ch_exc
import pyarrow as pa
from loguru import logger
from tenacity import (
    RetryCallState,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_fixed,
)

from tkati_core._native import encode_arrow
from tkati_core.clickhouse.settings import ClickHouseOutputSettings
from tkati_core.dlq import DlqContext, DlqTarget, Stage, dlq_envelope_table
from tkati_core.producer import Producer
from tkati_core.stats import PhaseStats

# ClickHouse server error codes that mean the *rows* are bad, not the server or
# the connection: parse and value errors. Names verified against
# `errorCodeToName` in `clickhouse local`. Only these send an insert down the
# recursive split to the DLQ, and only these skip the retries — no wait fixes a
# bad row. Anything else is retried and then raised, so the node rewinds its
# batch instead of emptying it into the DLQ.
#
# Rebind this set at startup to change the policy; there is no setting for it.
#
# Schema-shape errors are deliberately absent: TYPE_MISMATCH (53),
# NO_SUCH_COLUMN_IN_TABLE (16), THERE_IS_NO_COLUMN (8),
# SIZES_OF_COLUMNS_DOESNT_MATCH (9), NUMBER_OF_COLUMNS_DOESNT_MATCH (20), and
# 43, 44, 50, 70. A missed migration rejects every row alike, so treating it as
# a data error would drain whole batches into the DLQ. It should stop the node.
CH_DATA_ERROR_CODES: frozenset[int] = frozenset(
    {
        6,  # CANNOT_PARSE_TEXT
        25,  # CANNOT_PARSE_ESCAPE_SEQUENCE
        26,  # CANNOT_PARSE_QUOTED_STRING
        27,  # CANNOT_PARSE_INPUT_ASSERTION_FAILED
        38,  # CANNOT_PARSE_DATE
        41,  # CANNOT_PARSE_DATETIME
        72,  # CANNOT_PARSE_NUMBER
        117,  # INCORRECT_DATA
        128,  # TOO_LARGE_ARRAY_SIZE
        131,  # TOO_LARGE_STRING_SIZE
        321,  # VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE
        349,  # CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN
        376,  # CANNOT_PARSE_UUID
        407,  # DECIMAL_OVERFLOW
        434,  # CANNOT_PARSE_PROTOBUF_SCHEMA
        441,  # CANNOT_PARSE_DOMAIN_VALUE_FROM_STRING
        467,  # CANNOT_PARSE_BOOL
        632,  # UNEXPECTED_DATA_AFTER_PARSED_VALUE
        675,  # CANNOT_PARSE_IPV4
        676,  # CANNOT_PARSE_IPV6
    }
)

# Attempts for an insert that failed for a reason other than the data.
_INSERT_ATTEMPTS = 3


def _is_data_error(err: BaseException) -> bool:
    """True when ClickHouse rejected the rows themselves.

    Keyed on the server error code, not on the exception class:
    `HttpClient._error_handler` picks `DatabaseError` or `OperationalError` by
    whether the request was retried, not by what went wrong, and sets `code`
    from the `X-ClickHouse-Exception-Code` header either way. A pure transport
    failure raises `OperationalError` with `code=None`. `name` is only populated
    when `show_clickhouse_errors` is on, so it is good for log lines and nothing
    else.

    Note this is unrelated to the driver's own DB-API `DataError` class, which
    can be raised client-side with no code and so counts as *not* a data error
    here.
    """
    return isinstance(err, ch_exc.Error) and err.code in CH_DATA_ERROR_CODES


def _describe(err: BaseException) -> str:
    """`err` for logs and DLQ records, with the ClickHouse error code, which `str(err)`
    leaves out when the server's error detail is suppressed. The code is what
    tells an operator whether it belongs in `CH_DATA_ERROR_CODES`."""
    if isinstance(err, ch_exc.Error) and err.code is not None:
        return f"{err} [code {err.code} {err.name or '?'}]"
    return str(err)


def _error_kind(err: BaseException) -> str:
    """The class of `err`, for grouping DLQ records: the ClickHouse code and
    name when there is one, the exception type otherwise."""
    if isinstance(err, ch_exc.Error) and err.code is not None:
        return f"{err.code} {err.name or '?'}"
    return type(err).__name__


def log_retry_attempt(retry_state: RetryCallState) -> None:
    exc = retry_state.outcome.exception() if retry_state.outcome is not None else None
    logger.warning(
        f"Retrying {retry_state.fn} after {exc}, "
        f"attempt {retry_state.attempt_number}/{_INSERT_ATTEMPTS}"
    )


@retry(
    # Data errors are not retried at all: no wait fixes a bad row, and those
    # sleeps are what made a recursive descent take half an hour (audit F3).
    # tenacity re-raises immediately when the predicate says no.
    retry=retry_if_exception(lambda err: not _is_data_error(err)),
    stop=stop_after_attempt(_INSERT_ATTEMPTS),
    wait=wait_fixed(1),
    before_sleep=log_retry_attempt,
    reraise=True,
)
def _insert_with_retry(
    ch_client: ch_driver.Client,
    table: str,
    arrow_table: pa.Table,
    deduplication_token: str,
) -> None:
    """Insert, retrying anything that isn't a data error (see `_is_data_error`)."""
    ch_client.insert_arrow(
        table=table,
        arrow_table=arrow_table,
        settings={
            "insert_deduplicate": 1,
            "insert_deduplication_token": deduplication_token,
        },
    )


def _table_slices(table: pa.Table, chunk_size: int) -> list[pa.Table]:
    return [table.slice(i, chunk_size) for i in range(0, len(table), chunk_size)]


def _insert_with_dlq_fallback(
    table: pa.Table,
    ch_client: ch_driver.Client,
    ch_table: str,
    dlq_producer: Producer,
    split_factor: int,
    deduplication_token: str,
    dlq_context: DlqContext | None = None,
) -> None:
    try:
        _insert_with_retry(
            ch_client=ch_client,
            table=ch_table,
            arrow_table=table,
            deduplication_token=deduplication_token,
        )
        return
    except Exception as err:
        if not _is_data_error(err):
            # Not the rows' fault: abort the descent and let the caller fail the
            # batch, rather than filing good rows in the DLQ as rejected. Raising
            # from inside this `except` skips every parent frame's handler, so
            # this unwinds the whole descent and logs exactly once.
            logger.error(
                f"Insert of {len(table)} rows failed for a reason other than the "
                f"data ({_describe(err)}), failing the batch"
            )
            raise
        if len(table) == 1:
            error_time = datetime.now(UTC)
            logger.error(
                f"Single row rejected by ClickHouse ({_describe(err)}), sending to DLQ"
            )
            dlq_producer.produce_dlq(
                table,
                error=_describe(err),
                error_kind=_error_kind(err),
                error_time=error_time,
                stage="produce",
                context=dlq_context if dlq_context is not None else DlqContext(),
            )
            return
        chunk_size = max(1, len(table) // split_factor)
        logger.warning(
            f"Chunk of {len(table)} rows rejected ({_describe(err)}), "
            f"splitting into chunks of {chunk_size} rows"
        )
        for i, chunk in enumerate(_table_slices(table, chunk_size)):
            _insert_with_dlq_fallback(
                chunk,
                ch_client,
                ch_table,
                dlq_producer,
                split_factor,
                f"{deduplication_token}/{i}",
                dlq_context=dlq_context,
            )


class ClickhouseProducer(Producer):
    def __init__(
        self,
        ch_client: ch_driver.Client,
        table: str,
        dlq_producer: Producer | None = None,
        split_factor: int = 10,
        dlq_context: DlqContext | None = None,
    ) -> None:
        self._ch_client = ch_client
        self._table = table
        self._dlq_producer = dlq_producer
        self._split_factor = split_factor
        self._dlq_context = dlq_context if dlq_context is not None else DlqContext()

    @classmethod
    def from_output_settings(
        cls,
        settings: ClickHouseOutputSettings,
        dlq_producer: Producer | None = None,
        dlq_context: DlqContext | None = None,
    ) -> "ClickhouseProducer":
        ch_client = ch.get_client(
            host=settings.connection.host,
            port=settings.connection.port,
            username=settings.connection.user,
            password=settings.connection.password,
            database=settings.table.database,
            secure=settings.connection.secure,
            # A timed-out insert can keep its session locked on the server.
            # Inserts need no session state; retries use a deduplication token.
            autogenerate_session_id=False,
        )
        return cls(
            ch_client=ch_client,
            table=settings.table.name,
            dlq_producer=dlq_producer,
            split_factor=settings.dlq_split_factor,
            # The failed primary output, never the DLQ's own destination.
            dlq_context=(dlq_context or DlqContext()).with_target(
                DlqTarget(
                    type=settings.type,
                    host=settings.connection.host,
                    port=settings.connection.port,
                    database=settings.table.database,
                    table=settings.table.name,
                )
            ),
        )

    def produce_arrow(
        self,
        data: pa.Table,
        stats: PhaseStats | None = None,
        tag: int | None = None,
    ) -> None:
        # All of it is `deliver`: clickhouse_connect serializes and sends inside
        # one call, so there is no seam to put `serialize`/`enqueue` on. That
        # includes the retry and DLQ fallback, whose own producer is deliberately
        # not handed `stats` — its time is already inside this block, and
        # recording it again would count it twice. The split doesn't sleep (data
        # errors aren't retried), so isolating bad rows costs round-trips here,
        # not minutes.
        stats = stats if stats is not None else PhaseStats(phases=())

        with stats.phase("producer/deliver"):
            # One identity per logical insert, shared by every retry. Do not
            # use tag: it is a process-local delivery counter and can repeat.
            deduplication_token = uuid4().hex
            try:
                _insert_with_retry(
                    ch_client=self._ch_client,
                    table=self._table,
                    arrow_table=data,
                    deduplication_token=deduplication_token,
                )
            except Exception as err:
                if not _is_data_error(err) or self._dlq_producer is None:
                    raise
                logger.warning(
                    f"Batch of {len(data)} rows rejected by ClickHouse "
                    f"({_describe(err)}), isolating the bad rows with "
                    f"split_factor={self._split_factor}"
                )
                _insert_with_dlq_fallback(
                    table=data,
                    ch_client=self._ch_client,
                    ch_table=self._table,
                    dlq_producer=self._dlq_producer,
                    split_factor=self._split_factor,
                    deduplication_token=deduplication_token,
                    dlq_context=self._dlq_context,
                )
                self._dlq_producer.flush()

    def produce_pylist(
        self,
        rows: list[dict],
        stats: PhaseStats | None = None,
        tag: int | None = None,
    ) -> None:
        stats = stats if stats is not None else PhaseStats(phases=())
        with stats.phase("producer/serialize"):
            table = pa.Table.from_pylist(rows)
        self.produce_arrow(table, stats=stats)

    def produce_dlq(
        self,
        data: pa.Table,
        *,
        error: str,
        error_kind: str,
        error_time: datetime,
        stage: Stage,
        context: DlqContext,
    ) -> None:
        """Write the Arrow envelope, with `node`, `source` and `target` as named
        tuples, but `time` as a DateTime and `event` as JSON text.

        Serialize events directly from Arrow, without Python type inference
        or a JSON decode/re-encode that could lose numeric precision.
        `time` is the failure time, truncated to seconds for a ClickHouse
        DateTime, even when the column has DEFAULT now(). ClickHouse tuples
        are not nullable, so an unknown part arrives as empty values.
        """
        table = dlq_envelope_table(
            data,
            time=error_time,
            error=error,
            error_kind=error_kind,
            stage=stage,
            context=context,
        )
        timestamp = error_time.astimezone(UTC).replace(microsecond=0)
        table = table.set_column(
            table.schema.get_field_index("time"),
            "time",
            pa.array([timestamp] * len(data), type=pa.timestamp("s", tz="UTC")),
        )
        table = table.set_column(
            table.schema.get_field_index("event"),
            "event",
            pa.array(
                [payload.decode() for payload in encode_arrow(data).payloads()],
                type=pa.string(),
            ),
        )
        self.produce_arrow(table)

    def wait_delivered(self, tag: int, timeout: float | None = None) -> bool:
        """Always True: an insert has either succeeded or raised by the time
        `produce_arrow` returns, so there is nothing to wait for. `tag` is
        accepted by the produce methods only to match `Producer`."""
        return True

    def flush(self, stats: PhaseStats | None = None) -> None:
        """No-op: ClickHouse inserts are synchronous, nothing to flush. Their
        wait is recorded as `producer/deliver` by produce_arrow instead."""

    def close(self) -> None:
        self._ch_client.close()
