"""MongoDB Change Streams consumer for CDC."""
import time
from datetime import datetime
from typing import Dict, Any, Optional
from pymongo import MongoClient
from pymongo.errors import PyMongoError, OperationFailure
from bson import BSON
from bson.json_util import dumps, loads, default as bson_default
import structlog

from src.config.settings import settings
from src.utils.logging_config import get_logger
from src.cdc.kafka_producer import KafkaEventProducer

logger = get_logger(__name__)


class ChangeStreamConsumer:
    """Consumer for MongoDB Change Streams."""
    
    def __init__(self, collections: Optional[list] = None):
        """
        Initialize Change Stream consumer.
        
        Args:
            collections: List of collection names to monitor. If None, monitors all collections.
        """
        self.collections = collections or ["orders", "devices", "user_activity"]
        self.client = MongoClient(settings.MONGO_URI)
        self.db = self.client[settings.MONGO_DATABASE]
        self.kafka_producer = KafkaEventProducer()
        self.running = False
        self.resume_token = None
        
        logger.info(
            "change_stream_consumer_initialized",
            collections=self.collections,
            database=settings.MONGO_DATABASE
        )
    
    def transform_change_event(self, change_event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Transform MongoDB change event to standardized format.
        
        Args:
            change_event: Raw MongoDB change event
            
        Returns:
            Transformed event dictionary
        """
        operation_type = change_event.get("operationType")
        collection = change_event.get("ns", {}).get("coll", "unknown")
        document_key = change_event.get("documentKey", {})
        document_id = str(document_key.get("_id", "unknown"))
        
        # Extract full document for insert/replace operations
        full_document = change_event.get("fullDocument")
        
        # Extract update description for update operations
        update_description = change_event.get("updateDescription", {})
        updated_fields = update_description.get("updatedFields", {})
        removed_fields = update_description.get("removedFields", [])
        
        # Convert timestamps to ISO format strings
        # Use bson.json_util for proper serialization of BSON types
        cluster_time = change_event.get("clusterTime")
        wall_time = change_event.get("wallTime")
        
        # Handle MongoDB Timestamp objects - convert to datetime then ISO string
        try:
            if cluster_time:
                # clusterTime is a Timestamp object, convert to datetime
                if hasattr(cluster_time, "as_datetime"):
                    dt = cluster_time.as_datetime()
                elif isinstance(cluster_time, datetime):
                    dt = cluster_time
                else:
                    # Try to parse as datetime
                    dt = datetime.utcnow()
                timestamp_str = dt.isoformat() + "Z"
            else:
                timestamp_str = datetime.utcnow().isoformat() + "Z"
        except Exception:
            timestamp_str = datetime.utcnow().isoformat() + "Z"
        
        try:
            if wall_time:
                if isinstance(wall_time, datetime):
                    source_timestamp_str = wall_time.isoformat() + "Z"
                elif hasattr(wall_time, "isoformat"):
                    source_timestamp_str = wall_time.isoformat() + "Z"
                else:
                    source_timestamp_str = datetime.utcnow().isoformat() + "Z"
            else:
                source_timestamp_str = datetime.utcnow().isoformat() + "Z"
        except Exception:
            source_timestamp_str = datetime.utcnow().isoformat() + "Z"
        
        # Transform to standardized format
        transformed_event = {
            "event_id": f"{collection}_{document_id}_{int(time.time() * 1000)}",
            "collection": collection,
            "document_id": document_id,
            "operation": operation_type.upper(),
            "timestamp": timestamp_str,
            "source_timestamp": source_timestamp_str,
            "data": {
                "full_document": full_document,
                "updated_fields": updated_fields if updated_fields else None,
                "removed_fields": removed_fields if removed_fields else None,
                "document_key": document_key,
            }
        }
        
        # Add resume token for fault tolerance
        if "_id" in change_event or "resumeToken" in change_event:
            self.resume_token = change_event.get("_id") or change_event.get("resumeToken")
            # Convert resume token to JSON-serializable format
            if self.resume_token:
                try:
                    # Try to convert BSON types to JSON
                    transformed_event["resume_token"] = dumps(self.resume_token) if self.resume_token else None
                except:
                    transformed_event["resume_token"] = str(self.resume_token)
        
        return transformed_event
    
    def process_change_event(self, change_event: Dict[str, Any]):
        """
        Process a single change event.
        
        Args:
            change_event: MongoDB change event
        """
        try:
            transformed_event = self.transform_change_event(change_event)
            
            # Send to Kafka
            collection = transformed_event["collection"]
            document_id = transformed_event["document_id"]
            
            self.kafka_producer.send_event(transformed_event, collection, document_id)
            
            logger.info(
                "change_event_processed",
                collection=collection,
                document_id=document_id,
                operation=transformed_event["operation"],
                event_id=transformed_event["event_id"]
            )
            
        except Exception as e:
            logger.error(
                "change_event_processing_error",
                error=str(e),
                change_event=change_event,
                exc_info=True
            )
    
    def create_change_stream(self, resume_after: Optional[Dict] = None):
        """
        Create MongoDB change stream.
        
        Args:
            resume_after: Resume token to resume from a specific point
            
        Returns:
            Change stream cursor
        """
        pipeline = [
            {
                "$match": {
                    "operationType": {"$in": ["insert", "update", "replace", "delete"]}
                }
            }
        ]
        
        try:
            if len(self.collections) == 1:
                # Single collection stream
                collection = self.db[self.collections[0]]
                change_stream = collection.watch(
                    pipeline=pipeline,
                    resume_after=resume_after,
                    full_document="updateLookup"  # Include full document for updates
                )
            else:
                # Multi-collection stream
                change_stream = self.db.watch(
                    pipeline=pipeline,
                    resume_after=resume_after,
                    full_document="updateLookup"
                )
            
            logger.info("change_stream_created", collections=self.collections)
            return change_stream
            
        except OperationFailure as e:
            logger.error(
                "change_stream_creation_failed",
                error=str(e),
                collections=self.collections
            )
            raise
    
    def run(self):
        """Run the change stream consumer."""
        self.running = True
        logger.info("change_stream_consumer_started")
        
        retry_count = 0
        max_retries = 5
        retry_delay = 5
        
        while self.running:
            try:
                # Create change stream
                change_stream = self.create_change_stream(resume_after=self.resume_token)
                
                # Reset retry count on successful connection
                retry_count = 0
                
                logger.info("listening_for_changes", resume_token=self.resume_token)
                
                # Iterate over change stream
                for change_event in change_stream:
                    if not self.running:
                        break
                    
                    self.process_change_event(change_event)
                    
            except PyMongoError as e:
                retry_count += 1
                logger.error(
                    "change_stream_error",
                    error=str(e),
                    retry_count=retry_count,
                    max_retries=max_retries,
                    exc_info=True
                )
                
                if retry_count >= max_retries:
                    logger.critical(
                        "change_stream_max_retries_exceeded",
                        error=str(e)
                    )
                    break
                
                time.sleep(retry_delay)
                
            except KeyboardInterrupt:
                logger.info("change_stream_interrupted")
                break
                
            except Exception as e:
                logger.error(
                    "unexpected_error",
                    error=str(e),
                    exc_info=True
                )
                time.sleep(retry_delay)
        
        self.stop()
    
    def stop(self):
        """Stop the change stream consumer."""
        self.running = False
        self.kafka_producer.close()
        self.client.close()
        logger.info("change_stream_consumer_stopped")


def main():
    """Main function to run the change stream consumer."""
    import signal
    import sys
    
    consumer = ChangeStreamConsumer()
    
    def signal_handler(sig, frame):
        logger.info("shutdown_signal_received")
        consumer.stop()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        consumer.run()
    except KeyboardInterrupt:
        consumer.stop()


if __name__ == "__main__":
    main()

