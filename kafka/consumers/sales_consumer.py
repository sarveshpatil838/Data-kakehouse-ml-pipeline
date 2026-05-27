"""
Kafka Sales Events Consumer
Consumes from Kafka topics and writes to S3 Bronze layer in Parquet batches.
"""
import json
import logging
import os
import io
from datetime import datetime, timezone
from typing import List
from dataclasses import dataclass, asdict
from confluent_kafka import Consumer, KafkaError, KafkaException
import boto3
import pyarrow as pa
import pyarrow.parquet as pq

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    "group.id": "sales-s3-sink",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "max.poll.interval.ms": 300000,
    "session.timeout.ms": 30000,
}

S3_BUCKET = os.getenv("S3_BUCKET", "my-data-lake")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))
FLUSH_INTERVAL_SECONDS = int(os.getenv("FLUSH_INTERVAL_SECONDS", "60"))


class S3SinkConsumer:
    TOPICS = ["sales.opportunities.v1", "sales.leads.v1"]

    def __init__(self):
        self.consumer = Consumer(KAFKA_CONFIG)
        self.s3 = boto3.client("s3")
        self.buffer: List[dict] = []
        self.last_flush = datetime.now(timezone.utc)
        logger.info(f"Consumer initialized, subscribing to: {self.TOPICS}")

    def should_flush(self) -> bool:
        elapsed = (datetime.now(timezone.utc) - self.last_flush).total_seconds()
        return len(self.buffer) >= BATCH_SIZE or elapsed >= FLUSH_INTERVAL_SECONDS

    def flush_to_s3(self, topic: str):
        if not self.buffer:
            return
        now = datetime.now(timezone.utc)
        s3_key = (
            f"bronze/{topic.replace('.', '/')}/"
            f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
            f"{now.strftime('%H%M%S')}-{len(self.buffer)}.parquet"
        )
        table = pa.Table.from_pylist(self.buffer)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)
        self.s3.put_object(Bucket=S3_BUCKET, Key=s3_key, Body=buf.read())
        logger.info(f"Flushed {len(self.buffer)} records → s3://{S3_BUCKET}/{s3_key}")
        self.buffer.clear()
        self.last_flush = datetime.now(timezone.utc)

    def process_message(self, msg) -> dict:
        value = json.loads(msg.value().decode("utf-8"))
        value["_kafka_topic"] = msg.topic()
        value["_kafka_partition"] = msg.partition()
        value["_kafka_offset"] = msg.offset()
        value["_ingested_at"] = datetime.now(timezone.utc).isoformat()
        return value

    def write_to_dlq(self, msg, error: str):
        """Write failed messages to Dead Letter Queue."""
        dlq_key = f"bronze/dlq/{msg.topic()}/{datetime.now().strftime('%Y/%m/%d/%H%M%S')}-{msg.offset()}.json"
        payload = {
            "raw": msg.value().decode("utf-8", errors="replace"),
            "error": error,
            "topic": msg.topic(),
            "partition": msg.partition(),
            "offset": msg.offset(),
        }
        self.s3.put_object(Bucket=S3_BUCKET, Key=dlq_key, Body=json.dumps(payload))
        logger.warning(f"DLQ: {dlq_key}")

    def run(self):
        self.consumer.subscribe(self.TOPICS)
        logger.info("Consumer started, polling...")
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    if self.should_flush():
                        for topic in self.TOPICS:
                            self.flush_to_s3(topic)
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.info(f"Reached end of partition: {msg.topic()} [{msg.partition()}]")
                    else:
                        raise KafkaException(msg.error())
                    continue
                try:
                    record = self.process_message(msg)
                    self.buffer.append(record)
                    if self.should_flush():
                        self.flush_to_s3(msg.topic())
                        self.consumer.commit(asynchronous=False)
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    self.write_to_dlq(msg, str(e))
        except KeyboardInterrupt:
            logger.info("Shutting down consumer...")
        finally:
            for topic in self.TOPICS:
                self.flush_to_s3(topic)
            self.consumer.close()


if __name__ == "__main__":
    consumer = S3SinkConsumer()
    consumer.run()
