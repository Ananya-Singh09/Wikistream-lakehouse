"""Minimal Server-Sent Events parser (the protocol Wikimedia EventStreams uses).

An SSE stream is plain text. Each event is a block of `field: value` lines ended by a
blank line. `data:` lines are joined with newlines; lines starting with `:` are comments
(the server sends them as keep-alives).
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass


@dataclass
class SSEEvent:
    data: str | None
    event: str = "message"
    id: str | None = None


def iter_sse(lines: Iterable[str | bytes]) -> Iterator[SSEEvent]:
    data: list[str] = []
    event = "message"
    event_id: str | None = None

    for raw in lines:
        line = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
        line = line.rstrip("\r\n")

        if line == "":
            if data or event_id is not None:
                yield SSEEvent(data="\n".join(data) if data else None, event=event, id=event_id)
            data, event, event_id = [], "message", None
            continue
        if line.startswith(":"):
            continue

        field, _, value = line.partition(":")
        value = value[1:] if value.startswith(" ") else value
        if field == "data":
            data.append(value)
        elif field == "event":
            event = value
        elif field == "id":
            event_id = value
        # "retry" and unknown fields are ignored
