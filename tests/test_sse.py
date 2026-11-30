from __future__ import annotations

from druido._sse import SSEEvent, SSEParser


def test_basic_events_and_comments() -> None:
    p = SSEParser()
    events = p.push(
        b": keepalive\n"
        b'event: stdout\ndata: {"data":"hello\\n"}\n\n'
        b'event: exit\ndata: {"exit_code":0,"duration_ms":12.5}\n\n'
    )
    assert events == [
        SSEEvent(event="stdout", data='{"data":"hello\\n"}'),
        SSEEvent(event="exit", data='{"exit_code":0,"duration_ms":12.5}'),
    ]
    assert p.end() == []


def test_split_utf8_and_crlf_across_chunks() -> None:
    raw = (
        '\ufeffevent: stdout\r\ndata: {"data":"héllo 👋"}\r\n\r\ndata: line1\rdata: line2\r\r'
    ).encode("utf-8")

    # Feed 1 byte at a time to stress-test multi-byte UTF-8 and split CRLF.
    p = SSEParser()
    collected: list[SSEEvent] = []
    for i in range(len(raw)):
        collected.extend(p.push(raw[i : i + 1]))
    collected.extend(p.end())

    assert collected == [
        SSEEvent(event="stdout", data='{"data":"héllo 👋"}'),
        SSEEvent(event="message", data="line1\nline2"),
    ]


def test_unterminated_trailing_event_is_discarded() -> None:
    p = SSEParser()
    assert p.push(b'event: stdout\ndata: {"data":"partial"}\n') == []
    assert p.end() == []


def test_event_without_data_is_ignored() -> None:
    p = SSEParser()
    assert p.push(b"event: stdout\n\n") == []
    assert p.push(b"data: ok\n\n") == [SSEEvent(event="message", data="ok")]
