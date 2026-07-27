"""
Second consumer on the same topic, different consumer group.

Same topic  → both get every message (independent bookmarks).
Different group → this app does its own job without stealing work from `learners`.
"""

import json

from kafka import KafkaConsumer

BOOTSTRAP = "localhost:9092"
TOPIC = "greetings"
GROUP = "shouters"  # different from consumer.py ("learners")


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        api_version=(3, 9, 0),
    )

    print(
        f"shouter listening on '{TOPIC}' (group '{GROUP}')… Ctrl+C to stop", flush=True
    )
    try:
        for msg in consumer:
            text = str(msg.value.get("text", "")).upper()
            print(f"SHOUT: {text} (offset={msg.offset})", flush=True)
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
