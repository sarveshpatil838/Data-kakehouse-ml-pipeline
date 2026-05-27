"""
Kafka Sales Events Producer
Streams sales events (orders, opportunities, leads) to Kafka topics.
"""
import json
import time
import uuid
import random
import logging
from datetime import datetime, timezone
from dataclasses import dataclass, asdict
from typing import Optional
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "acks": "all",
    "retries": 5,
    "enable.idempotence": True,
    "compression.type": "snappy",
}

SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")

SALES_EVENT_SCHEMA = """
{
  "type": "record",
  "name": "SalesEvent",
  "namespace": "com.dataplatform.sales",
  "fields": [
    {"name": "event_id", "type": "string"},
    {"name": "event_type", "type": {"type": "enum", "name": "EventType",
      "symbols": ["OPPORTUNITY_CREATED", "OPPORTUNITY_UPDATED", "DEAL_CLOSED_WON", "DEAL_CLOSED_LOST", "LEAD_CREATED"]}},
    {"name": "opportunity_id", "type": "string"},
    {"name": "account_name", "type": "string"},
    {"name": "deal_value", "type": "double"},
    {"name": "stage", "type": "string"},
    {"name": "owner_id", "type": "string"},
    {"name": "region", "type": "string"},
    {"name": "created_at", "type": "long", "logicalType": "timestamp-millis"}
  ]
}
"""


@dataclass
class SalesEvent:
    event_id: str
    event_type: str
    opportunity_id: str
    account_name: str
    deal_value: float
    stage: str
    owner_id: str
    region: str
    created_at: int  # epoch millis


class SalesEventsProducer:
    TOPICS = {
        "opportunities": "sales.opportunities.v1",
        "leads": "sales.leads.v1",
        "metrics": "sales.metrics.v1",
    }

    STAGES = ["Prospecting", "Qualification", "Proposal", "Negotiation", "Closed Won", "Closed Lost"]
    REGIONS = ["AMER", "EMEA", "APAC", "LATAM"]
    EVENT_TYPES = ["OPPORTUNITY_CREATED", "OPPORTUNITY_UPDATED", "DEAL_CLOSED_WON", "DEAL_CLOSED_LOST"]

    def __init__(self):
        self.producer = Producer(KAFKA_CONFIG)
        schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
        self.avro_serializer = AvroSerializer(
            schema_registry_client,
            SALES_EVENT_SCHEMA,
            lambda event, ctx: asdict(event),
        )
        logger.info("Producer initialized, connected to Kafka")

    def delivery_report(self, err, msg):
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(f"Delivered to {msg.topic()} [{msg.partition()}] offset {msg.offset()}")

    def generate_event(self) -> SalesEvent:
        return SalesEvent(
            event_id=str(uuid.uuid4()),
            event_type=random.choice(self.EVENT_TYPES),
            opportunity_id=str(uuid.uuid4()),
            account_name=f"Acme Corp {random.randint(1, 1000)}",
            deal_value=round(random.uniform(10_000, 500_000), 2),
            stage=random.choice(self.STAGES),
            owner_id=f"REP-{random.randint(100, 999)}",
            region=random.choice(self.REGIONS),
            created_at=int(datetime.now(timezone.utc).timestamp() * 1000),
        )

    def produce(self, event: SalesEvent, topic: str):
        self.producer.produce(
            topic=topic,
            key=event.opportunity_id.encode("utf-8"),
            value=self.avro_serializer(event, SerializationContext(topic, MessageField.VALUE)),
            on_delivery=self.delivery_report,
        )
        self.producer.poll(0)

    def run(self, events_per_second: int = 10):
        logger.info(f"Starting producer: {events_per_second} events/sec")
        interval = 1.0 / events_per_second
        count = 0
        try:
            while True:
                event = self.generate_event()
                self.produce(event, self.TOPICS["opportunities"])
                count += 1
                if count % 100 == 0:
                    logger.info(f"Produced {count} events")
                time.sleep(interval)
        except KeyboardInterrupt:
            logger.info("Shutting down producer...")
        finally:
            self.producer.flush()
            logger.info(f"Total events produced: {count}")


if __name__ == "__main__":
    producer = SalesEventsProducer()
    producer.run(events_per_second=10)
