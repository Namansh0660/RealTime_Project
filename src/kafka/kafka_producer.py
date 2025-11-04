"""
kafka_producer.py
Phase-3 drop-in Kafka producer wrapper with automatic failover to console.
Handles lazy connection, error retries, and safe shutdown.
"""

import json
import time
from loguru import logger
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable
from src.utils.config_loader import CONFIG

class KafkaMessageProducer:
    def __init__(self, topic_name: str):
        self.topic_name = topic_name
        self.bootstrap_servers = CONFIG.get("KAFKA_BROKER_URL", "localhost:9092")
        self._producer = None
        self._init_producer()

    def _init_producer(self):
        """Initialize KafkaProducer with retries."""
        for attempt in range(3):
            try:
                self._producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    retries=3,
                    linger_ms=5,
                    max_in_flight_requests_per_connection=5,
                )
                logger.info(f"Kafka producer connected to {self.bootstrap_servers}")
                return
            except NoBrokersAvailable:
                logger.warning(f"Kafka broker not available (attempt {attempt+1}/3). Retrying...")
                time.sleep(2)
        logger.error("Failed to connect to Kafka after retries. Producer fallback to console mode.")
        self._producer = None

    def publish_message(self, message: dict):
        """
        Publish a message to Kafka, or log to console if not connected.
        """
        if not self._producer:
            logger.debug("[Kafka-fallback] " + json.dumps(message, ensure_ascii=False))
            return False
        try:
            future = self._producer.send(self.topic_name, message)
            future.get(timeout=10)
            logger.debug(f"Published message to Kafka topic '{self.topic_name}'")
            return True
        except KafkaError as e:
            logger.error(f"Kafka publish error: {e}")
            return False

    def flush(self):
        if self._producer:
            self._producer.flush()

    def close(self):
        if self._producer:
            try:
                self._producer.flush()
                self._producer.close()
                logger.info("Kafka producer closed cleanly.")
            except Exception as e:
                logger.warning(f"Error closing Kafka producer: {e}")
