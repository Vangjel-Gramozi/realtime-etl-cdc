"""Kafka producer for CDC events."""
import time
import json
from typing import Dict, Any, Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError
import structlog

from src.config.settings import settings
from src.config.kafka_config import create_kafka_producer, get_partition_key
from src.utils.logging_config import get_logger

logger = get_logger(__name__)


class KafkaEventProducer:
    """Producer for sending CDC events to Kafka."""
    
    def __init__(self):
        """Initialize Kafka event producer."""
        self.producer = create_kafka_producer()
        self.topic = settings.KAFKA_TOPIC_CDC_EVENTS
        self.send_count = 0
        self.error_count = 0
        
        logger.info(
            "kafka_event_producer_initialized",
            topic=self.topic,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS
        )
    
    def send_event(
        self,
        event: Dict[str, Any],
        collection: str,
        document_id: str,
        retry_count: int = 3
    ) -> bool:
        """
        Send CDC event to Kafka.
        
        Args:
            event: Transformed CDC event
            collection: Collection name (for partition key)
            document_id: Document ID (for partition key)
            retry_count: Number of retry attempts
            
        Returns:
            True if successful, False otherwise
        """
        try:
            # Generate partition key for ordering
            partition_key = get_partition_key(collection, document_id)
            
            # Serialize event
            event_json = json.dumps(event, default=str)
            
            # Send to Kafka with callback
            future = self.producer.send(
                self.topic,
                key=partition_key,
                value=event,
                timestamp_ms=int(time.time() * 1000)
            )
            
            # Wait for delivery (with timeout)
            record_metadata = future.get(timeout=10)
            
            self.send_count += 1
            
            logger.debug(
                "event_sent_to_kafka",
                topic=record_metadata.topic,
                partition=record_metadata.partition,
                offset=record_metadata.offset,
                collection=collection,
                document_id=document_id,
                event_id=event.get("event_id")
            )
            
            return True
            
        except KafkaError as e:
            self.error_count += 1
            logger.error(
                "kafka_send_error",
                error=str(e),
                collection=collection,
                document_id=document_id,
                event_id=event.get("event_id"),
                retry_count=retry_count,
                exc_info=True
            )
            
            # Retry logic
            if retry_count > 0:
                time.sleep(0.5)  # Exponential backoff would be better
                return self.send_event(event, collection, document_id, retry_count - 1)
            
            return False
            
        except Exception as e:
            self.error_count += 1
            logger.error(
                "unexpected_kafka_error",
                error=str(e),
                collection=collection,
                document_id=document_id,
                event_id=event.get("event_id"),
                exc_info=True
            )
            return False
    
    def flush(self):
        """Flush all pending messages."""
        try:
            self.producer.flush(timeout=30)
            logger.info("kafka_producer_flushed")
        except Exception as e:
            logger.error("kafka_flush_error", error=str(e))
    
    def close(self):
        """Close the Kafka producer."""
        try:
            self.flush()
            self.producer.close(timeout=30)
            
            logger.info(
                "kafka_producer_closed",
                total_sent=self.send_count,
                total_errors=self.error_count
            )
        except Exception as e:
            logger.error("kafka_close_error", error=str(e))

