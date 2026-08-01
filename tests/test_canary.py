from producer.canary import is_canary


def test_canary_event_detected():
    event = {
        "$schema": "/mediawiki/recentchange/1.0.1",
        "meta": {"stream": "mediawiki.recentchange", "domain": "canary", "dt": "2026-08-01T16:15:00.000Z"},
    }
    assert is_canary(event) is True


def test_real_event_not_canary():
    event = {
        "meta": {"stream": "mediawiki.recentchange", "domain": "en.wikipedia.org"},
        "wiki": "enwiki",
        "title": "Some_Page",
    }
    assert is_canary(event) is False


def test_missing_meta_not_canary():
    assert is_canary({}) is False
