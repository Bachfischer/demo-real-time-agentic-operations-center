"""`uv run validate-setup` reads hackathon_ready and prints its latest record as one JSON line, or
says on one line why it can't and exits 1. The reader is faked: no broker."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.schema_registry.error import SchemaRegistryError

from scripts import validate_setup
from scripts.common.topic_reader import TopicNotFound

ROOT = Path(__file__).resolve().parents[1]
CARD = Path("runs/pre-provisioned/credentials/me.env")
READY = {"status": "OK", "details": "If you can read this you are ready for the hackathon"}
# What the participant sees on success, as asked for.
READY_LINE = '{"status":"OK","details":"If you can read this you are ready for the hackathon"}'


@pytest.fixture
def run(monkeypatch, capsys):
    """Run the command over a fake read: the records it returns, or the exception it raises. Returns
    (stdout, the SystemExit's message or None) and the topics read."""
    reads: list[tuple[str, dict]] = []

    def go(read):
        def fake_read(card, topic, **kw):
            reads.append((topic, kw))
            if isinstance(read, Exception):
                raise read
            return read

        monkeypatch.setattr(validate_setup, "load_card", lambda creds: (CARD, {"AIOPS_KAFKA_API_KEY": "k"}))
        monkeypatch.setattr(validate_setup, "read_topic", fake_read)
        try:
            validate_setup.main([])
            failure = None
        except SystemExit as exc:
            failure = exc.code
        return capsys.readouterr().out, failure

    go.reads = reads
    return go


def test_the_record_prints_as_one_json_line_and_exits_0(run):
    out, failure = run([READY])
    assert failure is None
    assert out == READY_LINE + "\n"
    [(topic, kw)] = run.reads
    assert topic == "hackathon_ready"
    assert kw["quiet"] is True  # librdkafka's own log lines would break the one-line output


def test_the_latest_record_wins_when_terraform_wrote_it_twice(run):
    out, failure = run([{"status": "OK", "details": "an older copy"}, READY])
    assert (out, failure) == (READY_LINE + "\n", None)


@pytest.mark.parametrize(
    ("read", "says"),
    [
        ([], "hackathon_ready is empty"),
        (TopicNotFound("hackathon_ready"), "hackathon_ready doesn't exist in this cluster"),
        ([{"status": "FAILED", "details": "nope"}], 'holds {"status":"FAILED","details":"nope"}, not status OK'),
        (KafkaException(KafkaError(KafkaError._TRANSPORT)), f"Check AIOPS_KAFKA_BOOTSTRAP and the Kafka key on {CARD}"),
        (SchemaRegistryError(401, 40101, "Unauthorized"), f"Check the Schema Registry key on {CARD}"),
    ],
    ids=["empty", "missing", "not-ok", "kafka-refused", "schema-registry-refused"],
)
def test_a_failure_is_one_line_saying_why_and_prints_no_record(run, read, says):
    """SystemExit with a message: Python prints it to stderr and exits 1."""
    out, failure = run(read)
    assert out == ""
    assert isinstance(failure, str) and failure.startswith("✗ ")
    assert says in failure
    assert "\n" not in failure


def test_the_terraform_insert_writes_the_record_the_check_passes_on():
    """The INSERT in sql/ writes exactly the status and details the check prints."""
    sql = (ROOT / "sql/insert_hackathon_ready.sql").read_text()
    status, details = re.search(r"VALUES \('([^']*)', '([^']*)'\);", sql).groups()
    assert validate_setup.verdict([{"status": status, "details": details}]) == (0, READY_LINE)
