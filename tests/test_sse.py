from wikistream.producer.sse import iter_sse


def test_single_event():
    lines = ["event: message", 'id: [{"topic":"x","offset":5}]', 'data: {"a": 1}', ""]
    events = list(iter_sse(lines))
    assert len(events) == 1
    assert events[0].event == "message"
    assert events[0].id == '[{"topic":"x","offset":5}]'
    assert events[0].data == '{"a": 1}'


def test_multiline_data_comments_and_bytes():
    lines = [b": keep-alive", b"data: line1", b"data: line2", b"", "data:no-space", ""]
    events = list(iter_sse(lines))
    assert [e.data for e in events] == ["line1\nline2", "no-space"]


def test_incomplete_event_not_emitted():
    assert list(iter_sse(["data: half"])) == []


def test_crlf_and_blank_runs():
    events = list(iter_sse(["data: x\r\n", "\r\n", "", ""]))
    assert [e.data for e in events] == ["x"]
