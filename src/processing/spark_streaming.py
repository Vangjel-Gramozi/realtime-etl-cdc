"""PySpark Structured Streaming job for processing CDC events."""
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import StructType, StringType
import structlog

from src.config.settings import settings
from src.processing.transformations import (
    parse_cdc_event,
    handle_malformed_records,
    enrich_with_time_dimension,
    transform_orders,
    transform_devices,
    transform_user_activity,
    deduplicate_events,
)

logger = structlog.get_logger()


def create_spark_session() -> SparkSession:
    """
    Create and configure Spark session.
    
    Returns:
        Configured SparkSession
    """
    spark = SparkSession.builder \
        .appName(settings.SPARK_APP_NAME) \
        .master(settings.SPARK_MASTER) \
        .config("spark.sql.streaming.checkpointLocation", settings.SPARK_CHECKPOINT_LOCATION) \
        .config("spark.sql.streaming.schemaInference", "true") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
    
    # Set log level
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info("spark_session_created", app_name=settings.SPARK_APP_NAME)
    
    return spark


def create_kafka_source(spark: SparkSession, topic: str) -> 'DataFrame':
    """
    Create Kafka source stream.
    
    Args:
        spark: SparkSession
        topic: Kafka topic name
        
    Returns:
        DataFrame representing Kafka stream
    """
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", 1000) \
        .load()
    
    logger.info("kafka_source_created", topic=topic)
    
    return df


def process_cdc_stream(spark: SparkSession):
    """
    Process CDC events from Kafka stream.
    
    Args:
        spark: SparkSession
    """
    # Create Kafka source
    kafka_df = create_kafka_source(spark, settings.KAFKA_TOPIC_CDC_EVENTS)
    
    # Parse CDC events
    parsed_df = parse_cdc_event(kafka_df)
    
    # Handle malformed records
    valid_df, invalid_df = handle_malformed_records(parsed_df)
    
    # Log invalid records to dead letter queue (console for now)
    invalid_query = invalid_df.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime=f"{settings.SPARK_BATCH_INTERVAL_SECONDS} seconds") \
        .start()
    
    # Enrich with time dimension
    enriched_df = enrich_with_time_dimension(valid_df)
    
    # Deduplicate events
    deduplicated_df = deduplicate_events(enriched_df)
    
    # Transform by collection type
    orders_df = transform_orders(deduplicated_df)
    devices_df = transform_devices(deduplicated_df)
    user_activity_df = transform_user_activity(deduplicated_df)
    
    # Write to PostgreSQL for each collection
    from src.warehouse.postgres_sink import write_to_postgres
    
    # Orders query
    orders_query = orders_df.writeStream \
        .foreachBatch(lambda batch_df, batch_id: write_to_postgres(
            batch_df, "fact_orders", batch_id
        )) \
        .outputMode("update") \
        .trigger(processingTime=f"{settings.SPARK_BATCH_INTERVAL_SECONDS} seconds") \
        .start()
    
    # Devices query
    devices_query = devices_df.writeStream \
        .foreachBatch(lambda batch_df, batch_id: write_to_postgres(
            batch_df, "fact_device_activity", batch_id
        )) \
        .outputMode("update") \
        .trigger(processingTime=f"{settings.SPARK_BATCH_INTERVAL_SECONDS} seconds") \
        .start()
    
    # User activity query
    user_activity_query = user_activity_df.writeStream \
        .foreachBatch(lambda batch_df, batch_id: write_to_postgres(
            batch_df, "fact_user_activity", batch_id
        )) \
        .outputMode("update") \
        .trigger(processingTime=f"{settings.SPARK_BATCH_INTERVAL_SECONDS} seconds") \
        .start()
    
    logger.info("streaming_queries_started")
    
    # Wait for termination (only one query needs to be awaited, others run in parallel)
    try:
        # Wait for any query to terminate (they all run in parallel)
        import threading
        
        def wait_for_query(query, name):
            try:
                query.awaitTermination()
            except Exception as e:
                logger.error(f"query_{name}_error", error=str(e))
        
        threads = [
            threading.Thread(target=wait_for_query, args=(invalid_query, "invalid"), daemon=True),
            threading.Thread(target=wait_for_query, args=(orders_query, "orders"), daemon=True),
            threading.Thread(target=wait_for_query, args=(devices_query, "devices"), daemon=True),
            threading.Thread(target=wait_for_query, args=(user_activity_query, "user_activity"), daemon=True),
        ]
        
        for thread in threads:
            thread.start()
        
        # Wait for all threads
        for thread in threads:
            thread.join()
            
    except KeyboardInterrupt:
        logger.info("streaming_interrupted")
        invalid_query.stop()
        orders_query.stop()
        devices_query.stop()
        user_activity_query.stop()


def main():
    """Main function to run Spark streaming job."""
    spark = create_spark_session()
    
    try:
        process_cdc_stream(spark)
    except Exception as e:
        logger.error("spark_streaming_error", error=str(e), exc_info=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

