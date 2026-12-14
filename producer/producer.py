import argparse
import os
from datetime import datetime, timezone

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer


TOPIC = "insurance.policy.events"
SCHEMA_PATH = os.path.join(os.path.dirname(__file__), "..", "schemas", "policy_event.avsc")


def utc(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)


def ev(event_id, policy_id, product, version, etype, status, premium, ts):
    return {
        "event_id": event_id,
        "policy_id": policy_id,
        "product_code": product,
        "policy_version": version,
        "event_type": etype,
        "policy_status": status,
        "annual_premium_cents": premium,
        "event_time": utc(ts),
    }


EVENTS = {
    "E101-A": ev("E101-A", "POL-101", "AUTO_FULL", 1, "POLICY_ISSUED", "ACTIVE", 120000, "2026-11-20T09:00:00Z"),
    "E101-B": ev("E101-B", "POL-101", "AUTO_FULL", 2, "POLICY_ENDORSED", "ACTIVE", 135000, "2026-11-20T10:00:00Z"),
    "E101-C": ev("E101-C", "POL-101", "AUTO_FULL", 3, "POLICY_CANCELLED", "CANCELLED", 135000, "2026-11-20T11:00:00Z"),
    "E202-A": ev("E202-A", "POL-202", "AUTO_BASIC", 1, "POLICY_ISSUED", "ACTIVE", 90000, "2026-11-20T08:00:00Z"),
    "E202-B": ev("E202-B", "POL-202", "AUTO_BASIC", 2, "POLICY_CANCELLED", "CANCELLED", 90000, "2026-11-20T12:30:00Z"),
    "E202-C": ev("E202-C", "POL-202", "AUTO_BASIC", 3, "POLICY_REINSTATED", "ACTIVE", 95000, "2026-11-20T12:30:00Z"),
    "E303-A": ev("E303-A", "POL-303", "AUTO_BASIC", 1, "POLICY_ISSUED", "ACTIVE", -95000, "2026-11-20T12:30:00Z"),
    "E303-B": ev("E303-B", "POL-303", "AUTO_BASIC", 1, "POLICY_ISSUED", "CANCELLED", -95000, "2026-11-20T12:50:00Z"),
    "E404-A": ev("E404-A", "POL-404", "AUTO_BASIC", 1, "POLICY_ISSUED", "CANCELLED", 10000, "2026-11-20T12:50:00Z"),
    "E404-B": ev("E404-B", "POL-404", "AUTO_BASIC", 1, "POLICY_ISSUED", "ACTIVE", 10000, "2026-11-20T12:50:00Z"),
}

BATCHES = {
    1: ["E101-A", "E101-C", "E202-A", "E202-B"],
    2: ["E101-B", "E101-C", "E202-C"],
    3: ["E101-B", "E101-C", "E202-C"],
    4: ["E303-A"],
    5: ["E303-B"],
    6: ["E404-A"],
    7: ["E404-B"],
}


def delivery_report(err, msg):
    if err:
        print(f"ERROR entregando {msg.key()}: {err}")
    else:
        print(f"OK key={msg.key()} partition={msg.partition()} offset={msg.offset()}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=int, choices=[1, 2, 3, 4, 5,6,7], required=True)
    args = parser.parse_args()

    sr_client = SchemaRegistryClient({
        "url": os.environ["SCHEMA_REGISTRY_URL"],       
        "basic.auth.user.info": os.environ["SCHEMA_REGISTRY_AUTH"],
    })

    with open(SCHEMA_PATH) as f:
        schema_str = f.read()

    avro_serializer = AvroSerializer(sr_client, schema_str)

    producer = SerializingProducer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "security.protocol": "SSL",
        "ssl.ca.location": "certs/ca.pem",
        "ssl.certificate.location": "certs/service.cert",
        "ssl.key.location": "certs/service.key",
        "key.serializer": StringSerializer("utf_8"),
        "value.serializer": avro_serializer,
        "enable.idempotence": False,
    })

    for event_id in BATCHES[args.batch]:
        event = EVENTS[event_id]
        producer.produce(topic=TOPIC, key=event["policy_id"], value=event,
                         on_delivery=delivery_report)

    producer.flush()
    print(f"Tanda {args.batch} publicada: {len(BATCHES[args.batch])} mensajes")


if __name__ == "__main__":
    main()