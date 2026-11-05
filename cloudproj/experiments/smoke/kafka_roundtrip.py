"""Minimal Kafka produce/consume round trip on localhost:9092."""

from confluent_kafka import Consumer, Producer

BOOT = {"bootstrap.servers": "localhost:9092"}
TOPIC = "ride-requests"


def main() -> None:
    """Produce one message, consume it back, and print ``KAFKA_OK``."""
    p = Producer(BOOT)
    p.produce(TOPIC, b'{"zone":"Wan Chai","t":1}')
    p.flush(10)

    c = Consumer(
        {
            **BOOT,
            "group.id": "t-roundtrip",
            "auto.offset.reset": "earliest",
        }
    )
    c.subscribe([TOPIC])
    msg = c.poll(10)
    assert msg is not None and msg.error() is None, msg
    print(msg.value())
    c.close()
    print("KAFKA_OK")


if __name__ == "__main__":
    main()
