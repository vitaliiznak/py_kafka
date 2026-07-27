"""
Producer = the app that WRITES messages to a Kafka topic.

send() is async: it buffers the message and returns a Future immediately.
Delivery confirmation comes later via:
  - future.get()           → block until ack (or error)
  - future.add_callback()  → success callback
  - future.add_errback()   → failure callback
"""

import json
import time
from typing import Any

from kafka import KafkaProducer
from kafka.errors import KafkaError
from kafka.producer.future import FutureRecordMetadata, RecordMetadata

BOOTSTRAP = "localhost:9092"
TOPIC = "greetings"


def on_success(metadata: RecordMetadata, message: dict[str, Any]) -> None:
    print(
        f"delivered {message} -> "
        f"topic={metadata.topic} partition={metadata.partition} offset={metadata.offset}",
        flush=True,
    )


def on_error(exc: Exception, message: dict[str, Any]) -> None:
    print(f"FAILED {message}: {exc}", flush=True)


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        # When is it "delivered"?
        #   acks=0  → don't wait (fast, can lose messages)
        #   acks=1  → leader broker wrote it
        #   acks=all → all in-sync replicas wrote it (safest)
        acks="all",
        api_version=(3, 9, 0),
    )

    for i in range(1, 6):
        message = {"id": i, "text": f"hello kafka #{i}"}
        future: FutureRecordMetadata = producer.send(TOPIC, value=message)

        # Lambdas bind `message`; kafka passes metadata/error as the sole arg
        future.add_callback(lambda md, msg=message: on_success(md, msg))
        future.add_errback(lambda exc, msg=message: on_error(exc, msg))

        time.sleep(0.5)

    # Wait until buffered sends finish (callbacks run before this returns)
    producer.flush()
    producer.close()
    print("done")


if __name__ == "__main__":
    main()
