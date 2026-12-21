# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import hashlib
import logging
import os
import time
from collections import deque
from collections.abc import Generator, Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING

from airflow.configuration import conf
from airflow.utils.log.file_task_handler import (
    FileTaskHandler,
    StructuredLogMessage,
    _log_stream_to_parsed_log_stream,
)
from airflow.utils.log.logging_mixin import ExternalLoggingMixin
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from typing import BinaryIO, TypeAlias

    from airflow.models.taskinstance import TaskInstance
    from airflow.models.taskinstancehistory import TaskInstanceHistory
    from airflow.utils.log.file_task_handler import LogHandlerOutputStream, LogMetadata

LogReaderOutputStream: TypeAlias = Generator[str, None, None]

READ_BATCH_SIZE = 1024
MAX_LOG_PAGE_BYTES = 5 * 1024 * 1024
MAX_LINE_BYTES = 1024 * 1024
MAX_SCAN_BYTES = 2 * MAX_LOG_PAGE_BYTES
TRUNCATED_LINE = "[Log line truncated: line or page scan limit exceeded]"


@dataclass
class TaskLogPage:
    """A bounded page of task-log entries."""

    content: list[StructuredLogMessage]
    has_more_after: bool
    start: int
    file_start: int | None = None
    file_end: int | None = None


def _reverse_lines(file: BinaryIO, end: int) -> Iterator[tuple[int, int, bytes | None]]:
    """Read complete lines backwards, retaining at most one bounded line across blocks."""
    floor = max(0, end - MAX_SCAN_BYTES)
    boundary = end
    parts: list[bytes] = []
    while end > floor:
        size = min(end - floor, 64 * 1024)
        end -= size
        file.seek(end)
        block = file.read(size)
        if len(block) != size:
            raise OSError("Log truncated while reading")
        right = size
        while (newline := block.rfind(b"\n", 0, right)) >= 0:
            pos = end + newline + 1
            if boundary - pos > MAX_LINE_BYTES:
                yield pos, boundary, None
            else:
                parts.append(block[newline + 1 : right])
                yield pos, boundary, b"".join(reversed(parts))
            parts.clear()
            boundary = pos - 1
            right = newline
        if boundary - end <= MAX_LINE_BYTES:
            parts.append(block[:right])
        else:
            parts.clear()
    if boundary > floor:
        yield floor, boundary, None if floor or boundary > MAX_LINE_BYTES else b"".join(reversed(parts))


def _forward_lines(file: BinaryIO, offset: int, size: int) -> Iterator[tuple[int, int, bytes | None]]:
    stop = min(size, offset + MAX_SCAN_BYTES)
    file.seek(offset)
    while (pos := file.tell()) < stop:
        raw = file.readline(min(MAX_LINE_BYTES + 1, stop - pos))
        if not raw:
            raise OSError("Log truncated while reading")
        if raw.endswith(b"\n"):
            yield pos, file.tell() - 1, raw[:-1]
        elif file.tell() == size and len(raw) <= MAX_LINE_BYTES:
            yield pos, size, raw
        else:
            while file.tell() < stop and not raw.endswith(b"\n"):
                raw = file.readline(min(64 * 1024, stop - file.tell()))
                if not raw:
                    raise OSError("Log truncated while reading")
            # The next cursor is boundary + 1, even when the scan budget cut the line.
            yield pos, file.tell() - 1, None


def _file_page(
    file: BinaryIO,
    *,
    size: int,
    offset: int,
    backwards: bool,
    limit: int,
    live: bool,
    positions: list[int] | None = None,
) -> TaskLogPage:
    """Page a single append-only log in file order using byte boundaries, never row counts."""
    if offset > size:
        # A truncated file invalidates the cursor. Resume at the latest page.
        offset, backwards = size, True

    start = end = offset
    entries: list[StructuredLogMessage] = []
    retained = 0
    more = backwards and offset < size
    lines = _reverse_lines(file, offset) if backwards else _forward_lines(file, offset, size)
    for pos, boundary, raw in lines:
        if live and boundary == size and raw:
            if not backwards:
                break
            # Retry a writer's unfinished last line on the next poll.
            start = end = pos
            continue
        if raw is not None and not raw.rstrip(b"\r"):
            if backwards:
                start = pos
            else:
                end = min(size, boundary + 1)
            continue
        if len(entries) == limit:
            more = True
            break
        line = TRUNCATED_LINE if raw is None else raw.removesuffix(b"\r").decode("utf-8", errors="replace")
        _, _, entry = next(_log_stream_to_parsed_log_stream((line,)))
        retained += len(entry.model_dump_json().encode())
        if entries and retained > MAX_LOG_PAGE_BYTES:
            if not backwards:
                more = True
            break
        entries.append(entry)
        if positions is not None:
            positions.append(pos)
        if backwards:
            start = pos
            if len(entries) == limit:
                break
        else:
            end = min(size, boundary + 1)
    if not backwards and end < size and end - offset >= MAX_SCAN_BYTES:
        more = True
    if backwards:
        entries.reverse()
        if positions is not None:
            positions.reverse()
    return TaskLogPage(entries, more, start=0, file_start=start, file_end=end)


def _local_file_page(
    path: Path,
    *,
    before: int | None,
    after: int | None,
    live: bool,
    limit: int,
    positions: list[int],
    first: bool,
) -> TaskLogPage | None:
    """Use a byte cursor for a single running or large completed task log."""
    try:
        if not path.is_file() or list(path.parent.glob(path.name + "*")) != [path]:
            return None
        with path.open("rb") as file:
            size = file.seek(0, os.SEEK_END)
            offset = before if before is not None else after
            if offset is None and not live and size <= MAX_LOG_PAGE_BYTES:
                return None
            return _file_page(
                file,
                size=size,
                offset=0 if first else (size if offset is None else offset),
                backwards=not first and after is None,
                positions=positions,
                limit=limit,
                live=live,
            )
    except OSError:
        logging.getLogger(__name__).debug("Local task log unavailable during pagination", exc_info=True)
        return None


def _merge_live_tail(
    page: TaskLogPage,
    positions: list[int],
    snapshot: list[StructuredLogMessage],
    seen: list[str],
    *,
    tail: bool,
    limit: int,
) -> list[str]:
    """Merge a rolling executor/worker snapshot without replaying it on each poll."""

    def key(entry: StructuredLogMessage) -> str:
        # Keep log text out of the signed (but client-readable) continuation token.
        return hashlib.blake2b(entry.model_dump_json().encode(), digest_size=10).hexdigest()

    previous = set(seen)
    known = previous.union(key(entry) for entry in page.content)
    snapshot_by_key = {key(entry): entry for entry in snapshot}
    fresh = [entry for identity, entry in snapshot_by_key.items() if identity not in known]

    if not tail:
        # A pod line can reach the shared file one polling interval later.
        page.content = [entry for entry in page.content if not entry.timestamp or key(entry) not in previous]
    remaining = MAX_LOG_PAGE_BYTES - sum(len(entry.model_dump_json().encode()) for entry in page.content)
    accepted = []
    for entry in reversed(fresh):
        cost = len(entry.model_dump_json().encode())
        if tail:
            while page.content and (len(page.content) + len(accepted) >= limit or cost > remaining):
                remaining += len(page.content.pop(0).model_dump_json().encode())
                positions.pop(0)
                page.file_start = positions[0] if positions else page.file_end
        if cost > remaining or len(page.content) + len(accepted) >= limit:
            break
        accepted.append(entry)
        remaining -= cost
    page.content.extend(reversed(accepted))
    if accepted and all(entry.timestamp for entry in page.content):
        page.content.sort(key=lambda entry: entry.sort_key)
    if tail or not snapshot:
        return list(snapshot_by_key) if snapshot else seen
    known.update(key(entry) for entry in accepted)
    return [identity for identity in snapshot_by_key if identity in known]


def _read_page_from_stream(
    log_stream: LogHandlerOutputStream,
    *,
    limit: int,
    max_bytes: int = MAX_LOG_PAGE_BYTES,
    start: int | None,
    tail: bool,
) -> TaskLogPage:
    """Read a bounded page without building a complete in-memory log list."""
    if tail:
        tail_entries: deque[StructuredLogMessage] = deque()
        entry_sizes: deque[int] = deque()
        retained_bytes = 0
        total = 0
        for entry in log_stream:
            entry_size = len(entry.model_dump_json().encode())
            tail_entries.append(entry)
            entry_sizes.append(entry_size)
            retained_bytes += entry_size
            total += 1
            while len(tail_entries) > 1 and (len(tail_entries) > limit or retained_bytes > max_bytes):
                tail_entries.popleft()
                retained_bytes -= entry_sizes.popleft()
        return TaskLogPage(
            content=list(tail_entries),
            has_more_after=False,
            start=max(0, total - len(tail_entries)),
        )

    page_start = start or 0
    entries: list[StructuredLogMessage] = []
    retained_bytes = 0
    has_more_after = False
    for index, entry in enumerate(log_stream):
        if index < page_start:
            continue
        entry_size = len(entry.model_dump_json().encode())
        if len(entries) == limit or (entries and retained_bytes + entry_size > max_bytes):
            has_more_after = True
            break
        entries.append(entry)
        retained_bytes += entry_size
    return TaskLogPage(content=entries, has_more_after=has_more_after, start=page_start)


class TaskLogReader:
    """Task log reader."""

    STREAM_LOOP_SLEEP_SECONDS = 1
    """Time to sleep between loops while waiting for more logs"""

    STREAM_LOOP_STOP_AFTER_EMPTY_ITERATIONS = 10
    """Number of empty loop iterations before stopping the stream"""

    @staticmethod
    def get_no_log_state_message(ti: TaskInstance | TaskInstanceHistory) -> Iterator[StructuredLogMessage]:
        """Yield standardized no-log messages for a given TI state."""
        if ti.state == TaskInstanceState.SKIPPED:
            msg = "Task was skipped — no logs available."
        elif ti.state == TaskInstanceState.UPSTREAM_FAILED:
            msg = "Task did not run because upstream task(s) failed."
        else:
            msg = "No logs available for this task."

        yield StructuredLogMessage(
            timestamp=None,
            event="::group::Log message source details",
        )
        yield StructuredLogMessage(timestamp=None, event="::endgroup::")
        yield StructuredLogMessage(
            timestamp=ti.updated_at or datetime.now(timezone.utc),
            event=msg,
        )

    def read_log_chunks(
        self,
        ti: TaskInstance | TaskInstanceHistory,
        try_number: int | None,
        metadata: LogMetadata,
    ) -> tuple[LogHandlerOutputStream, LogMetadata]:
        """
        Read chunks of Task Instance logs.

        :param ti: The taskInstance
        :param try_number:
        :param metadata: A dictionary containing information about how to read the task log

        The following is an example of how to use this method to read log:

        .. code-block:: python

            logs, metadata = task_log_reader.read_log_chunks(ti, try_number, metadata)
            logs = logs[0] if try_number is not None else logs

        where task_log_reader is an instance of TaskLogReader. The metadata will always
        contain information about the task log which can enable you read logs to the
        end.
        """
        if try_number == 0:
            msg = self.get_no_log_state_message(ti)  # returns StructuredLogMessage
            # one message + tell the caller it's the end so stream stops
            return msg, {"end_of_log": True}

        return self.log_handler.read(ti, try_number, metadata=metadata)

    def read_log_stream(
        self,
        ti: TaskInstance | TaskInstanceHistory,
        try_number: int | None,
        metadata: LogMetadata,
    ) -> Iterator[str]:
        """
        Continuously read log to the end.

        :param ti: The Task Instance
        :param try_number: the task try number
        :param metadata: A dictionary containing information about how to read the task log
        """
        if try_number is None:
            try_number = ti.try_number

        # Handle skipped / upstream_failed case directly
        if try_number == 0:
            for msg in self.get_no_log_state_message(ti):
                yield f"{msg.model_dump_json()}\n"
            return

        for key in ("end_of_log", "max_offset", "offset", "log_pos"):
            # https://mypy.readthedocs.io/en/stable/typed_dict.html#supported-operations
            metadata.pop(key, None)  # type: ignore[misc]
        empty_iterations = 0

        while True:
            log_stream, out_metadata = self.read_log_chunks(ti, try_number, metadata)
            yield from (f"{log.model_dump_json()}\n" for log in log_stream)

            if not out_metadata.get("end_of_log", False) and ti.state not in (
                TaskInstanceState.RUNNING,
                TaskInstanceState.DEFERRED,
            ):
                if log_stream:
                    empty_iterations = 0
                else:
                    # we did not receive any logs in this loop
                    # sleeping to conserve resources / limit requests on external services
                    time.sleep(self.STREAM_LOOP_SLEEP_SECONDS)
                    empty_iterations += 1
                    if empty_iterations >= self.STREAM_LOOP_STOP_AFTER_EMPTY_ITERATIONS:
                        # we have not received any logs for a while, so we stop the stream
                        # this is emitted as json to avoid breaking the ndjson stream format
                        yield '{"event": "Log stream stopped - End of log marker not found; logs may be incomplete."}\n'
                        return
            else:
                # https://mypy.readthedocs.io/en/stable/typed_dict.html#supported-operations
                metadata.clear()  # type: ignore[attr-defined]
                metadata.update(out_metadata)
                return

    def read_log_page(
        self,
        ti: TaskInstance | TaskInstanceHistory,
        try_number: int | None,
        metadata: LogMetadata,
        *,
        limit: int,
        start: int | None = None,
        tail: bool = False,
    ) -> tuple[TaskLogPage, LogMetadata]:
        """
        Read one bounded page of task logs.

        The underlying handler remains responsible for producing correctly ordered
        structured entries. This method intentionally retains no more than one page
        in memory while consuming that stream.
        """
        from airflow.logging_config import get_remote_task_log

        # Byte cursors are valid only for a single file, never for a merged remote stream.
        before, after = metadata.get("file_before"), metadata.get("file_after")
        first = (
            not tail
            and start is None
            and after is None
            and before is None
            and "log_pos" not in metadata
            and limit > 2
        )
        if (
            (first or tail or before is not None or after is not None)
            and try_number
            and type(self.log_handler) is FileTaskHandler
            and ti.state != TaskInstanceState.DEFERRED
            and get_remote_task_log() is None
        ):
            handler = self.log_handler
            relative_path = handler._render_filename(ti, try_number)
            path = Path(handler.local_base, relative_path)
            live = ti.try_number == try_number and ti.state == TaskInstanceState.RUNNING
            positions: list[int] = []
            page = _local_file_page(
                path,
                before=before,
                after=after,
                live=live,
                limit=limit - 2 if first else limit,
                positions=positions,
                first=first,
            )
            if page is not None and page.file_end is not None:
                result: LogMetadata = {"end_of_log": not live, "file_after": page.file_end}
                if first:
                    page.content[:0] = [
                        StructuredLogMessage(
                            event="::group::Log message source details", sources=[str(path)]
                        ),  # type: ignore[call-arg]
                        StructuredLogMessage(event="::endgroup::"),
                    ]
                if live and not page.has_more_after and before is None:
                    snapshot = handler.read_live_tail(ti, try_number, relative_path)
                    seen = metadata.get("live_seen", [])
                    if snapshot or seen:
                        result["live_seen"] = _merge_live_tail(
                            page,
                            positions,
                            snapshot,
                            seen,
                            tail=tail,
                            limit=limit,
                        )
                return page, result
        if before is not None or after is not None:
            # The file was rotated or removed. Re-anchor in the merged tail.
            tail = True
            metadata = {"end_of_log": False}

        page_metadata = dict(metadata)
        if self.supports_older_log_pages:
            # FileTaskHandler can stream bounded requests directly instead of first
            # accumulating the complete source stream in its temporary spill file.
            page_metadata["_bounded_read"] = True  # type: ignore[typeddict-unknown-key]
        log_stream, out_metadata = self.read_log_chunks(ti, try_number, page_metadata)  # type: ignore[arg-type]
        return _read_page_from_stream(log_stream, limit=limit, start=start, tail=tail), out_metadata

    @cached_property
    def log_handler(self):
        """Get the log handler which is configured to read logs."""
        task_log_reader = conf.get("logging", "task_log_reader")

        def handlers():
            """
            Yield all handlers first from airflow.task logger then root logger.

            Depending on whether we're in a running task, it could be in either of these locations.
            """
            yield from logging.getLogger("airflow.task").handlers
            yield from logging.getLogger().handlers

            fallback = FileTaskHandler(os.devnull)
            fallback.name = task_log_reader
            yield fallback

        return next((h for h in handlers() if h.name == task_log_reader), None)

    @property
    def supports_read(self):
        """Checks if a read operation is supported by a current log handler."""
        return hasattr(self.log_handler, "read")

    @property
    def supports_older_log_pages(self) -> bool:
        """Whether the configured handler can safely advertise backward page navigation."""
        return isinstance(self.log_handler, FileTaskHandler) and not isinstance(
            self.log_handler, ExternalLoggingMixin
        )

    @property
    def supports_external_link(self) -> bool:
        """Check if the logging handler supports external links (e.g. to Elasticsearch, Stackdriver, etc)."""
        if not isinstance(self.log_handler, ExternalLoggingMixin):
            return False

        return self.log_handler.supports_external_link
