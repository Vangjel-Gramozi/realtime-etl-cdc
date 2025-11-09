"""Kafka producer and consumer configuration."""
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError
import json
from typing import Dict, Any, Optional
import structlog

from src.config.settings import settings

logger = structlog.get_logger()


def create_kafka_producer(
    value_serializer=None,
    key_serializer=None,
    **kwargs
) -> KafkaProducer:
    """
    Create a Kafka producer with idempotent configuration.
    
    Args:
        value_serializer: Function to serialize message values
        key_serializer: Function to serialize message keys
        **kwargs: Additional producer configuration
        
    Returns:
        Configured KafkaProducer instance
    """
    default_config = {
        "bootstrap_servers": settings.KAFKA_BOOTSTRAP_SERVERS.split(","),
        "value_serializer": value_serializer or (lambda v: json.dumps(v).encode("utf-8")),
        "key_serializer": key_serializer or (lambda k: k.encode("utf-8") if k else None),
        # Idempotent producer settings
        # "enable_idempotence": True,
        "acks": "all",  # Wait for all in-sync replicas
        "retries": 10,
        "compression_type": "none",  # <-- disable snappy
        "max_in_flight_requests_per_connection": 5,
        # Compression
        "compression_type": "snappy",
        # Batch settings for performance
        "batch_size": 16384,
        "linger_ms": 10,
    }
    default_config.update(kwargs)
    
    try:
        producer = KafkaProducer(**default_config)
        logger.info("kafka_producer_created", bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS)
        return producer
    except Exception as e:
        logger.error("kafka_producer_creation_failed", error=str(e))
        raise


def create_kafka_consumer(
    topic: str,
    group_id: Optional[str] = None,
    value_deserializer=None,
    key_deserializer=None,
    **kwargs
) -> KafkaConsumer:
    """
    Create a Kafka consumer with appropriate configuration.
    
    Args:
        topic: Topic to consume from
        group_id: Consumer group ID (defaults to settings value)
        value_deserializer: Function to deserialize message values
        key_deserializer: Function to deserialize message keys
        **kwargs: Additional consumer configuration
        
    Returns:
        Configured KafkaConsumer instance
    """
    default_config = {
        "bootstrap_servers": settings.KAFKA_BOOTSTRAP_SERVERS.split(","),
        "group_id": group_id or settings.KAFKA_CONSUMER_GROUP,
        "value_deserializer": value_deserializer or (lambda v: json.loads(v.decode("utf-8"))),
        "key_deserializer": key_deserializer or (lambda k: k.decode("utf-8") if k else None),
        # Consumer settings
        "auto_offset_reset": "earliest",
        "enable_auto_commit": False,  # Manual commit for at-least-once semantics
        "max_poll_records": 500,
        "session_timeout_ms": 30000,
        "heartbeat_interval_ms": 10000,
    }
    default_config.update(kwargs)
    
    try:
        consumer = KafkaConsumer(topic, **default_config)
        logger.info(
            "kafka_consumer_created",
            topic=topic,
            group_id=default_config["group_id"],
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS
        )
        return consumer
    except Exception as e:
        logger.error("kafka_consumer_creation_failed", error=str(e), topic=topic)
        raise


def get_partition_key(collection: str, document_id: str) -> str:
    """
    Generate partition key for Kafka message.
    
    Ensures ordering per document by using collection + document_id as key.
    
    Args:
        collection: MongoDB collection name
        document_id: MongoDB document ID
        
    Returns:
        Partition key string
    """
    return f"{collection}:{document_id}"

