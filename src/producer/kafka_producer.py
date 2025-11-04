# src/kafka/kafka_producer.py
import json
import time
from typing import Optional
from loguru import logger
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable, KafkaError
from src.utils.config_loader import CONFIG

DEFAULT_BOOTSTRAP = "localhost:29092"  # host mapping from docker-compose for Windows

class KafkaMessageProducer:
    def __init__(self, topic_name: str, bootstrap_servers: Optional[str] = None, attempts: int = 5):
        from kafka import KafkaProducer
        from src.utils.config_loader import CONFIG
        import json

        DEFAULT_BOOTSTRAP = "localhost:29092"
        self.topic_name = topic_name
        self.bootstrap_servers = bootstrap_servers or CONFIG.get("KAFKA_BROKER", DEFAULT_BOOTSTRAP)
        self.attempts = attempts
        self.producer = None

        for attempt in range(1, attempts + 1):
            try:
                print(f"Attempting Kafka connection {attempt}/{attempts} -> {self.bootstrap_servers}")
                self.producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8")
                )
                print(f"Kafka producer connected to {self.bootstrap_servers}")
                break
            except Exception as e:
                print(f"Kafka connection attempt {attempt} failed: {e}")
                if attempt == attempts:
                    raise

    def _init_producer_with_retries(self):
        backoff = 1.0
        for attempt in range(1, self.attempts + 1):
            try:
                logger.info(f"Attempting Kafka connection {attempt}/{self.attempts} -> {self.bootstrap_servers}")
                self._producer = KafkaProducer(
                    bootstrap_servers=[self.bootstrap_servers],
                    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                    retries=5,
                    linger_ms=10,
                    acks="all",
                )
                logger.success(f"Kafka producer connected to {self.bootstrap_servers}")
                return
            except NoBrokersAvailable:
                logger.warning(f"No Kafka brokers available at {self.bootstrap_servers} (attempt {attempt}).")
            except Exception as e:
                logger.error(f"Kafka init error (attempt {attempt}): {e}")
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)

        logger.error("Kafka connection failed after retries — falling back to console output.")
        self._producer = None

    def publish_message(self, message: dict) -> bool:
        """
        Publish message to Kafka topic. Returns True if published, False on failure (or fallback).
        """
        if not self._producer:
            logger.debug("[kafka-fallback] " + json.dumps(message, ensure_ascii=False))
            return False

        try:
            future = self._producer.send(self.topic_name, value=message)
            # block until send completed (timeout to avoid hanging)
            future.get(timeout=10)
            logger.debug(f"Published message to topic '{self.topic_name}'")
            return True
        except KafkaError as e:
            logger.error(f"Kafka publish error: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error on publish: {e}")
            return False

    def flush(self):
        if self._producer:
            try:
                self._producer.flush(timeout=10)
            except Exception as e:
                logger.warning(f"Error flushing Kafka producer: {e}")

    def close(self):
        if self._producer:
            try:
                self._producer.flush(timeout=10)
                self._producer.close(timeout=10)
                logger.info("Kafka producer closed.")
            except Exception as e:
                logger.warning(f"Error closing kafka producer: {e}")
