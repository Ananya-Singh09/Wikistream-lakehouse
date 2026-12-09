from wikistream.producer.main import load_last_event_id, message_key, save_last_event_id, should_forward


def test_last_event_id_roundtrip(tmp_path):
    path = tmp_path / "state" / "last_id.txt"
    assert load_last_event_id(path) is None
    save_last_event_id(path, '[{"topic":"eqiad.mediawiki.recentchange","partition":0,"offset":42}]')
    assert load_last_event_id(path).endswith('"offset":42}]')
    assert not path.with_suffix(".tmp").exists()


def test_should_forward():
    assert should_forward({"wiki": "enwiki", "meta": {"domain": "en.wikipedia.org"}}, set())
    assert not should_forward({"wiki": "enwiki", "meta": {"domain": "canary"}}, set())
    assert should_forward({"wiki": "hiwiki", "meta": {}}, {"enwiki", "hiwiki"})
    assert not should_forward({"wiki": "dewiki", "meta": {}}, {"enwiki"})


def test_message_key_groups_by_page():
    assert message_key({"wiki": "enwiki", "title": "Cricket"}) == b"enwiki:Cricket"
