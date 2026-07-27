"""Watch the dead-letter topic — messages that learners failed to process."""

import json

from kafka import KafkaConsumer

BOOTSTRAP = "localhost:9092"
DLQ_TOPIC = "greetings.dlq"
GROUP = "dlq-inspectors"


def main() -> None:
    consumer = KafkaConsumer(
        DLQ_TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        api_version=(3, 9, 0),
    )
    print(f"watching DLQ '{DLQ_TOPIC}'… Ctrl+C to stop", flush=True)
    try:
        for msg in consumer:
            print(f"DLQ: {msg.value}", flush=True)
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
