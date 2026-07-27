"""Read greetings from Kafka and move failed messages to a dead-letter topic."""

import json
from typing import Any

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP = "localhost:9092"
TOPIC = "greetings"
DLQ_TOPIC = "greetings.dlq"
GROUP = "learners"


def decode_message(raw: bytes) -> dict[str, Any]:
    """Convert Kafka bytes to the JSON object expected by this consumer."""
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("message must be a JSON object")
    return payload


def handle(payload: dict[str, Any]) -> None:
    """Run the business logic for one message."""
    text = payload.get("text")
    if not isinstance(text, str):
        raise ValueError("'text' must be a string")

    # Send {"text": "FAIL boom"} to try the error path.
    if text.startswith("FAIL"):
        raise RuntimeError(f"simulated failure: {text}")

    print(f"received: {payload}", flush=True)


def send_to_dlq(producer: KafkaProducer, message: Any, error: Exception) -> None:
    """Store a failed message so it can be inspected or retried later."""
    failed_message = {
        "original": message.value.decode("utf-8", errors="replace"),
        "source_topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
        "error": str(error),
    }

    # Wait for Kafka to confirm the write. If it fails, KafkaError is raised and
    # the original message is not committed.
    producer.send(DLQ_TOPIC, value=failed_message).get(timeout=10)


def process_message(message: Any, dlq_producer: KafkaProducer) -> None:
    """Process one message, or safely move it to the DLQ."""
    try:
        payload = decode_message(message.value)
        handle(payload)
    except Exception as error:
        print(f"message failed at offset {message.offset}: {error}", flush=True)
        send_to_dlq(dlq_producer, message, error)
        print(f"moved to DLQ: {DLQ_TOPIC}", flush=True)


def main() -> None:
    consumer = None
    dlq_producer = None

    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=BOOTSTRAP,
            group_id=GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            value_deserializer=None,
            api_version=(3, 9, 0),
        )
        dlq_producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            acks="all",
            api_version=(3, 9, 0),
        )

        print(
            f"listening on '{TOPIC}' (group '{GROUP}'); Ctrl+C to stop",
            flush=True,
        )

        for message in consumer:
            process_message(message, dlq_producer)

            # Commit only after processing succeeds or DLQ delivery is confirmed.
            consumer.commit()

    except KeyboardInterrupt:
        print("\nstopped")
    except KafkaError as error:
        print(f"\nKafka error: {error}", flush=True)
        print("The current message was not committed and can be retried.", flush=True)
    finally:
        if consumer is not None:
            consumer.close()
        if dlq_producer is not None:
            dlq_producer.close()


if __name__ == "__main__":
    main()
