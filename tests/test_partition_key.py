from producer.main import partition_key


def test_uses_page_id_when_present():
    payload = {"database": "enwiki", "page_id": 12345, "title": "Ignored_When_Page_Id_Present"}
    assert partition_key(payload) == b"enwiki:12345"


def test_falls_back_to_title_for_recentchange():
    # recentchange never carries page_id — confirmed in docs/field_inventory.md.
    payload = {"wiki": "enwiki", "title": "Some_Page"}
    assert partition_key(payload) == b"enwiki:Some_Page"


def test_same_page_produces_same_key_across_streams():
    recentchange_event = {"wiki": "enwiki", "title": "Some_Page"}
    tags_event = {"database": "enwiki", "page_title": "Some_Page", "page_id": None}
    assert partition_key(recentchange_event) == partition_key(tags_event) == b"enwiki:Some_Page"


def test_unknown_wiki_does_not_crash():
    assert partition_key({}) == b"unknown:"
