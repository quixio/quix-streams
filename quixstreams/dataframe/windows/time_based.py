import itertools
import logging
from enum import Enum
from typing import TYPE_CHECKING, Any, Iterable, Literal, Optional

from quixstreams.context import message_context
from quixstreams.state import WindowedPartitionTransaction, WindowedState

from .base import (
    MultiAggregationWindowMixin,
    SingleAggregationWindowMixin,
    Window,
    WindowAfterUpdateCallback,
    WindowBeforeUpdateCallback,
    WindowKeyResult,
    WindowOnLateCallback,
    get_window_ranges,
)

if TYPE_CHECKING:
    from quixstreams.dataframe.dataframe import StreamingDataFrame

logger = logging.getLogger(__name__)


class ClosingStrategy(Enum):
    KEY = "key"
    PARTITION = "partition"

    @classmethod
    def new(cls, value: str) -> "ClosingStrategy":
        try:
            return ClosingStrategy[value.upper()]
        except KeyError:
            raise TypeError(
                'closing strategy must be one of "key" or "partition'
            ) from None


ClosingStrategyValues = Literal["key", "partition"]


class TimeWindow(Window):
    def __init__(
        self,
        name: str,
        dataframe: "StreamingDataFrame",
        on_late: Optional[WindowOnLateCallback] = None,
        before_update: Optional[WindowBeforeUpdateCallback] = None,
        after_update: Optional[WindowAfterUpdateCallback] = None,
        close_on_idle: bool = False,
    ):
        super().__init__(name=name, dataframe=dataframe)
        self._on_late = on_late
        self._before_update = before_update
        self._after_update = after_update
        self._close_on_idle = close_on_idle

        self._closing_strategy = ClosingStrategy.KEY

    @property
    def close_on_idle(self) -> bool:
        """Whether this window closes on wall-clock idle timeout, not only on
        new messages. See `expire_idle`."""
        return self._close_on_idle

    def final(
        self, closing_strategy: ClosingStrategyValues = "key"
    ) -> "StreamingDataFrame":
        """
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

        :param closing_strategy: the strategy to use when closing windows.
            Possible values:
              - `"key"` - messages advance time and close windows with the same key.
              If some message keys appear irregularly in the stream, the latest windows can remain unprocessed until a message with the same key is received.
              - `"partition"` - messages advance time and close windows for the whole partition to which this message key belongs.
              If timestamps between keys are not ordered, it may increase the number of discarded late messages.
              Default - `"key"`.
        """
        self._closing_strategy = ClosingStrategy.new(closing_strategy)
        if (
            self._close_on_idle
            and self._closing_strategy != ClosingStrategy.PARTITION
        ):
            raise ValueError(
                'close_on_idle=True requires closing_strategy="partition"; '
                "idle (wall-clock) closing is not supported for the "
                f'"{closing_strategy}" strategy.'
            )
        return super().final()

    def current(
        self, closing_strategy: ClosingStrategyValues = "key"
    ) -> "StreamingDataFrame":
        """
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

        :param closing_strategy: the strategy to use when closing windows.
            Possible values:
              - `"key"` - messages advance time and close windows with the same key.
              If some message keys appear irregularly in the stream, the latest windows can remain unprocessed until a message with the same key is received.
              - `"partition"` - messages advance time and close windows for the whole partition to which this message key belongs.
              If timestamps between keys are not ordered, it may increase the number of discarded late messages.
              Default - `"key"`.
        """
        if self._close_on_idle:
            raise ValueError(
                "close_on_idle=True is only supported with final() windows; "
                "current() already emits results on every update."
            )
        self._closing_strategy = ClosingStrategy.new(closing_strategy)
        return super().current()

    def _on_expired_window(
        self,
        value: Any,
        key: Any,
        start: int,
        end: int,
        timestamp_ms: int,
        late_by_ms: int,
    ) -> None:
        ctx = message_context()
        to_log = True
        # Trigger the "on_late" callback if provided.
        # Log the lateness warning if the callback returns True
        if self._on_late:
            to_log = self._on_late(
                value,
                key,
                timestamp_ms,
                late_by_ms,
                start,
                end,
                self._name,
                ctx.topic,
                ctx.partition,
                ctx.offset,
            )
        if to_log:
            logger.warning(
                "Skipping window processing for the closed window "
                f"timestamp_ms={timestamp_ms} "
                f"window={(start, end)} "
                f"late_by_ms={late_by_ms} "
                f"store_name={self._name} "
                f"partition={ctx.topic}[{ctx.partition}] "
                f"offset={ctx.offset}"
            )


class FixedTimeWindow(TimeWindow):
    def __init__(
        self,
        duration_ms: int,
        grace_ms: int,
        name: str,
        dataframe: "StreamingDataFrame",
        step_ms: Optional[int] = None,
        on_late: Optional[WindowOnLateCallback] = None,
        before_update: Optional[WindowBeforeUpdateCallback] = None,
        after_update: Optional[WindowAfterUpdateCallback] = None,
    ):
        super().__init__(
            name=name,
            dataframe=dataframe,
            on_late=on_late,
            before_update=before_update,
            after_update=after_update,
        )

        self._duration_ms = duration_ms
        self._grace_ms = grace_ms
        self._step_ms = step_ms

    def process_window(
        self,
        value: Any,
        key: Any,
        timestamp_ms: int,
        headers: Any,
        transaction: WindowedPartitionTransaction,
    ) -> tuple[Iterable[WindowKeyResult], Iterable[WindowKeyResult]]:
        state = transaction.as_state(prefix=key)
        duration_ms = self._duration_ms
        grace_ms = self._grace_ms
        before_update = self._before_update
        after_update = self._after_update

        collect = self.collect
        aggregate = self.aggregate

        ranges = get_window_ranges(
            timestamp_ms=timestamp_ms,
            duration_ms=duration_ms,
            step_ms=self._step_ms,
        )

        if self._closing_strategy == ClosingStrategy.PARTITION:
            latest_expired_window_end = transaction.get_latest_expired(prefix=b"")
            max_expired_window_end = max(
                timestamp_ms - grace_ms, latest_expired_window_end
            )
        else:
            state_ts = state.get_latest_timestamp() or 0
            latest_timestamp = max(timestamp_ms, state_ts)
            max_expired_window_end = latest_timestamp - grace_ms
        max_expired_window_start = max_expired_window_end - duration_ms
        updated_windows: list[WindowKeyResult] = []
        triggered_windows: list[WindowKeyResult] = []
        for start, end in ranges:
            if start <= max_expired_window_start:
                late_by_ms = max_expired_window_end - timestamp_ms
                self._on_expired_window(
                    value=value,
                    key=key,
                    start=start,
                    end=end,
                    timestamp_ms=timestamp_ms,
                    late_by_ms=late_by_ms,
                )
                continue

            # When collecting values, we only mark the window existence with None
            # since actual values are stored separately and combined into an array
            # during window expiration.
            aggregated = None

            if aggregate:
                current_value = state.get_window(start, end)
                if current_value is None:
                    current_value = self._initialize_value()

                # Check before_update trigger
                if before_update and before_update(
                    current_value, value, key, timestamp_ms, headers
                ):
                    # Get collected values for the result
                    # Do NOT include the current value - before_update means
                    # we expire BEFORE adding the current value
                    collected = state.get_from_collection(start, end) if collect else []

                    result = self._results(current_value, collected, start, end)
                    triggered_windows.append((key, result))
                    transaction.delete_window(start, end, prefix=key)
                    # Note: We don't delete from collection here - normal expiration
                    # will handle cleanup for both tumbling and hopping windows
                    continue

                aggregated = self._aggregate_value(current_value, value, timestamp_ms)

                # Check after_update trigger
                if after_update and after_update(
                    aggregated, value, key, timestamp_ms, headers
                ):
                    # Get collected values for the result
                    collected = []
                    if collect:
                        collected = state.get_from_collection(start, end)
                        # Add the current value that's being collected
                        collected.append(self._collect_value(value))

                    result = self._results(aggregated, collected, start, end)
                    triggered_windows.append((key, result))
                    transaction.delete_window(start, end, prefix=key)
                    # Note: We don't delete from collection here - normal expiration
                    # will handle cleanup for both tumbling and hopping windows
                    continue

                result = self._results(aggregated, [], start, end)
                updated_windows.append((key, result))
            elif collect and (before_update or after_update):
                # For collect-only windows, get the old collected values
                old_collected = state.get_from_collection(start, end)

                # Check before_update trigger (before adding new value)
                if before_update and before_update(
                    old_collected, value, key, timestamp_ms, headers
                ):
                    # Expire with the current collection (WITHOUT the new value)
                    result = self._results(None, old_collected, start, end)
                    triggered_windows.append((key, result))
                    transaction.delete_window(start, end, prefix=key)
                    # Note: We don't delete from collection here - normal expiration
                    # will handle cleanup for both tumbling and hopping windows
                    continue

                # Check after_update trigger (conceptually after adding new value)
                # For collect, "after update" means after the value would be added
                if after_update:
                    new_collected = [*old_collected, self._collect_value(value)]
                    if after_update(new_collected, value, key, timestamp_ms, headers):
                        result = self._results(None, new_collected, start, end)
                        triggered_windows.append((key, result))
                        transaction.delete_window(start, end, prefix=key)
                        # Note: We don't delete from collection here - normal expiration
                        # will handle cleanup for both tumbling and hopping windows
                        continue

            state.update_window(start, end, value=aggregated, timestamp_ms=timestamp_ms)

        if collect:
            state.add_to_collection(
                value=self._collect_value(value),
                id=timestamp_ms,
            )

        if self._closing_strategy == ClosingStrategy.PARTITION:
            expired_windows = self.expire_by_partition(
                transaction, max_expired_window_end, collect, key
            )
        else:
            expired_windows = self.expire_by_key(
                key, state, max_expired_window_start, collect
            )

        # Combine triggered windows with time-expired windows
        all_expired_windows = itertools.chain(expired_windows, triggered_windows)

        return updated_windows, all_expired_windows

    def expire_by_partition(
        self,
        transaction: WindowedPartitionTransaction,
        max_expired_end: int,
        collect: bool,
        message_key: Any,
    ) -> Iterable[WindowKeyResult]:
        step_ms = self._step_ms if self._step_ms else self._duration_ms
        for (
            window_start,
            window_end,
        ), aggregated, collected, prefix in transaction.expire_all_windows(
            max_end_time=max_expired_end,
            step_ms=step_ms,
            # Windows start on a multiple of the step, so they end this far past one
            offset_ms=self._duration_ms % step_ms,
            collect=collect,
            delete=True,
        ):
            yield (
                transaction.key_from_prefix(prefix, message_key),
                self._results(aggregated, collected, window_start, window_end),
            )

    def expire_idle(
        self,
        transaction: WindowedPartitionTransaction,
        now_ms: int,
    ) -> Iterable[WindowKeyResult]:
        """
        Close windows based on wall-clock time instead of event time, so that
        windows on an idle stream (no new messages) still emit their results.

        A window is closed once `now_ms` passes `window_end + grace_ms`, which
        mirrors the normal event-time expiry but uses the real clock as the
        driver. Only takes effect when `close_on_idle=True`; requires the
        "partition" closing strategy.

        :param transaction: the windowed partition transaction to expire from.
        :param now_ms: current wall-clock time in milliseconds.
        :return: an iterable of closed (key, window result) pairs.
        """
        if not self._close_on_idle:
            return
        max_expired_window_end = now_ms - self._grace_ms
        yield from self.expire_by_partition(
            transaction, max_expired_window_end, self.collect
        )

    def expire_by_key(
        self,
        key: Any,
        state: WindowedState,
        max_expired_start: int,
        collect: bool,
    ) -> Iterable[WindowKeyResult]:
        for (
            window_start,
            window_end,
        ), aggregated, collected, _ in state.expire_windows(
            max_start_time=max_expired_start,
            collect=collect,
        ):
            yield (key, self._results(aggregated, collected, window_start, window_end))


class FixedTimeWindowSingleAggregation(SingleAggregationWindowMixin, FixedTimeWindow):
    pass


class FixedTimeWindowMultiAggregation(MultiAggregationWindowMixin, FixedTimeWindow):
    pass
