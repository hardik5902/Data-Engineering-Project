from producer.stream_client import Checkpoint


def test_checkpoint_round_trip(tmp_path):
    path = tmp_path / "checkpoint.json"
    checkpoint = Checkpoint(path)

    assert checkpoint.load() is None

    checkpoint.save("some-event-id")
    assert checkpoint.load() == "some-event-id"


def test_checkpoint_survives_corrupt_file(tmp_path):
    path = tmp_path / "checkpoint.json"
    path.write_text("not json", encoding="utf-8")

    checkpoint = Checkpoint(path)
    assert checkpoint.load() is None


def test_checkpoint_creates_parent_dir(tmp_path):
    path = tmp_path / "nested" / "dir" / "checkpoint.json"
    checkpoint = Checkpoint(path)
    checkpoint.save("id-1")
    assert path.exists()
