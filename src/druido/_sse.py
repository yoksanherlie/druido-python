from __future__ import annotations

import codecs
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class SSEEvent:
    """One Server-Sent Event dispatched on a blank line."""

    event: str
    data: str


class SSEParser:
    """Incremental WHATWG ``text/event-stream`` parser.

    Safely decodes UTF-8 across arbitrary byte chunk boundaries, handles
    ``\\n``, ``\\r``, and ``\\r\\n`` line endings (including ``\\r\\n`` split
    across chunks), strips a leading UTF-8 BOM, ignores comments (such as
    ``: keepalive``), joins multi-line ``data`` fields with ``\\n``, and
    discards any trailing unterminated event on EOF.
    """

    __slots__ = (
        "_buf",
        "_data_lines",
        "_decoder",
        "_event_type",
        "_first",
        "_has_data",
        "_saw_cr",
    )

    def __init__(self) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._buf = ""
        self._saw_cr = False
        self._first = True
        self._event_type = ""
        self._data_lines: list[str] = []
        self._has_data = False

    def push(self, chunk: bytes | str) -> list[SSEEvent]:
        """Feed a chunk of bytes (or decoded text) and return completed events."""
        text = chunk if isinstance(chunk, str) else self._decoder.decode(chunk, final=False)
        if self._first and text:
            if text[0] == "\ufeff":
                text = text[1:]
            self._first = False
        return self._consume(text)

    def end(self) -> list[SSEEvent]:
        """Signal end of stream. Unterminated trailing events are discarded."""
        rest = self._decoder.decode(b"", final=True)
        out = self._consume(rest) if rest else []
        if self._buf:
            # A final line without a terminator cannot complete an event on its
            # own (that requires a blank line); process and clear state.
            self._process_line(self._buf)
            self._buf = ""
        return out

    def _consume(self, text: str) -> list[SSEEvent]:
        out: list[SSEEvent] = []
        if not text:
            return out
        start = 0
        i = 0
        length = len(text)
        # A '\r' at the end of the previous chunk may be followed by '\n' here.
        if self._saw_cr and text[0] == "\n":
            start = i = 1
        self._saw_cr = False
        while i < length:
            ch = text[i]
            if ch != "\n" and ch != "\r":
                i += 1
                continue
            line = self._buf + text[start:i]
            self._buf = ""
            if ch == "\r":
                if i + 1 < length:
                    if text[i + 1] == "\n":
                        i += 1
                else:
                    self._saw_cr = True
            start = i + 1
            i += 1
            ev = self._process_line(line)
            if ev is not None:
                out.append(ev)
        self._buf += text[start:]
        return out

    def _process_line(self, line: str) -> SSEEvent | None:
        if line == "":
            return self._dispatch()
        if line[0] == ":":
            return None  # comment / keepalive
        colon = line.find(":")
        if colon == -1:
            field = line
            value = ""
        else:
            field = line[:colon]
            value = line[colon + 1 :]
            if value.startswith(" "):
                value = value[1:]
        if field == "event":
            self._event_type = value
        elif field == "data":
            self._data_lines.append(value)
            self._has_data = True
        # `id`, `retry`, and unknown fields are ignored: the SDK never reconnects.
        return None

    def _dispatch(self) -> SSEEvent | None:
        has_data = self._has_data
        ev = SSEEvent(event=self._event_type or "message", data="\n".join(self._data_lines))
        self._event_type = ""
        self._data_lines = []
        self._has_data = False
        return ev if has_data else None
