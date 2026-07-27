import json
import unittest
from types import SimpleNamespace

from kafka.errors import KafkaError

import consumer


class FakeFuture:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.timeout = None

    def get(self, timeout: int) -> None:
        self.timeout = timeout
        if self.error:
            raise self.error


class FakeProducer:
    def __init__(self, error: Exception | None = None) -> None:
        self.future = FakeFuture(error)
        self.sent = []

    def send(self, topic: str, value: object) -> FakeFuture:
        self.sent.append((topic, value))
        return self.future


def make_message(value: bytes) -> SimpleNamespace:
    return SimpleNamespace(
        value=value,
        topic=consumer.TOPIC,
        partition=0,
        offset=12,
    )


class ConsumerTests(unittest.TestCase):
    def test_decode_message_requires_a_json_object(self) -> None:
        self.assertEqual(
            consumer.decode_message(b'{"text": "hello"}'),
            {"text": "hello"},
        )

        with self.assertRaisesRegex(ValueError, "JSON object"):
            consumer.decode_message(b'["hello"]')

    def test_valid_message_is_not_sent_to_dlq(self) -> None:
        producer = FakeProducer()

        consumer.process_message(make_message(b'{"text": "hello"}'), producer)

        self.assertEqual(producer.sent, [])

    def test_failed_message_is_sent_to_dlq(self) -> None:
        producer = FakeProducer()

        consumer.process_message(make_message(b'{"text": "FAIL boom"}'), producer)

        topic, value = producer.sent[0]
        self.assertEqual(topic, consumer.DLQ_TOPIC)
        self.assertEqual(json.loads(value["original"]), {"text": "FAIL boom"})
        self.assertEqual(value["offset"], 12)
        self.assertIn("simulated failure", value["error"])
        self.assertEqual(producer.future.timeout, 10)

    def test_dlq_error_is_not_hidden(self) -> None:
        producer = FakeProducer(KafkaError("DLQ is unavailable"))

        with self.assertRaises(KafkaError):
            consumer.process_message(make_message(b"not JSON"), producer)


if __name__ == "__main__":
    unittest.main()
