"""Data transformation functions for PySpark."""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, from_json, when, lit, current_timestamp, to_timestamp,
    year, month, dayofmonth, hour, minute, dayofweek, weekofyear, quarter,
    regexp_replace, trim, upper, lower, coalesce, struct, json_tuple, get_json_object
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
    TimestampType, BooleanType, MapType, ArrayType, LongType
)
from pyspark.sql import functions as F
from typing import Dict, Any, Tuple
import structlog

logger = structlog.get_logger()


# Schema for CDC events from Kafka
# Note: data field is a JSON string that will be parsed separately
CDC_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("collection", StringType(), nullable=False),
    StructField("document_id", StringType(), nullable=False),
    StructField("operation", StringType(), nullable=False),
    StructField("timestamp", StringType(), nullable=True),  # Keep as string, parse later
    StructField("source_timestamp", StringType(), nullable=True),  # Keep as string, parse later
    StructField("data", StringType(), nullable=True),  # JSON string
    StructField("resume_token", StringType(), nullable=True),
])


def parse_cdc_event(df: DataFrame, schema: StructType = None) -> DataFrame:
    """
    Parse CDC event from Kafka JSON format.
    
    Args:
        df: Input DataFrame with Kafka messages
        schema: Schema for parsing (defaults to CDC_EVENT_SCHEMA)
        
    Returns:
        DataFrame with parsed CDC events
    """
    if schema is None:
        schema = CDC_EVENT_SCHEMA
    
    # Parse value column (Kafka value is JSON string)
    # First, parse the outer JSON structure
    parsed_df = df.select(
        col("key").cast("string").alias("partition_key"),
        from_json(col("value").cast("string"), schema).alias("cdc_event"),
        col("timestamp").alias("kafka_timestamp"),
        col("partition"),
        col("offset")
    )
    
    # Extract fields from cdc_event and parse nested data field
    parsed_df = parsed_df.select(
        "partition_key",
        "kafka_timestamp",
        "partition",
        "offset",
        "cdc_event.event_id",
        "cdc_event.collection",
        "cdc_event.document_id",
        "cdc_event.operation",
        "cdc_event.timestamp",
        "cdc_event.source_timestamp",
        "cdc_event.data",  # This is a JSON string that needs further parsing
        "cdc_event.resume_token"
    )
    
    return parsed_df


def handle_malformed_records(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """
    Handle malformed records by splitting into valid and invalid DataFrames.
    
    Args:
        df: Input DataFrame
        
    Returns:
        Tuple of (valid_df, invalid_df)
    """
    # Filter valid records (non-null event_id, collection, document_id)
    valid_df = df.filter(
        col("event_id").isNotNull() &
        col("collection").isNotNull() &
        col("document_id").isNotNull()
    )
    
    # Filter invalid records
    invalid_df = df.filter(
        col("event_id").isNull() |
        col("collection").isNull() |
        col("document_id").isNull()
    )
    
    return valid_df, invalid_df


def enrich_with_time_dimension(df: DataFrame, timestamp_col: str = "source_timestamp") -> DataFrame:
    """
    Enrich DataFrame with time dimension fields.
    
    Args:
        df: Input DataFrame
        timestamp_col: Name of timestamp column
        
    Returns:
        DataFrame with time dimension fields
    """
    # Parse timestamp strings to timestamp type
    # Try to parse source_timestamp first, then timestamp, then use current timestamp
    timestamp_expr = coalesce(
        when(col(timestamp_col).isNotNull(), 
             to_timestamp(col(timestamp_col), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")),
        when(col("timestamp").isNotNull(),
             to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")),
        when(col("kafka_timestamp").isNotNull(),
             to_timestamp(col("kafka_timestamp").cast("string"), "yyyy-MM-dd HH:mm:ss.SSS")),
        current_timestamp()
    )
    
    enriched_df = df.withColumn("timestamp_parsed", timestamp_expr) \
        .withColumn("year", year("timestamp_parsed")) \
        .withColumn("quarter", quarter("timestamp_parsed")) \
        .withColumn("month", month("timestamp_parsed")) \
        .withColumn("week", weekofyear("timestamp_parsed")) \
        .withColumn("day", dayofmonth("timestamp_parsed")) \
        .withColumn("hour", hour("timestamp_parsed")) \
        .withColumn("minute", minute("timestamp_parsed")) \
        .withColumn("day_of_week", dayofweek("timestamp_parsed")) \
        .withColumn("is_weekend", col("day_of_week").isin([1, 7])) \
        .withColumn("etl_processed_at", current_timestamp())
    
    return enriched_df


def transform_orders(df: DataFrame) -> DataFrame:
    """
    Transform orders collection data.
    
    Args:
        df: Input DataFrame with orders CDC events
        
    Returns:
        Transformed DataFrame for orders fact table
    """
    # Filter orders collection
    orders_df = df.filter(col("collection") == "orders")
    
    # Parse the data field (which is a JSON string)
    # The data field contains nested JSON: {"full_document": {...}, ...}
    # We need to parse it as a map/struct first, then parse the nested full_document
    # Since full_document is a nested JSON object (not string), we use get_json_object
    orders_df = orders_df.withColumn(
        "full_document_json",
        F.get_json_object(col("data"), "$.full_document")
    )
    
    # Parse full_document JSON string
    order_doc_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("shipping_address", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True),
    ])
    
    orders_df = orders_df.withColumn(
        "order_doc",
        from_json(col("full_document_json"), order_doc_schema)
    )
    
    # Extract fields
    orders_transformed = orders_df.select(
        col("event_id"),
        coalesce(col("order_doc.order_id"), col("document_id")).alias("order_id"),
        col("operation").alias("cdc_operation"),
        col("timestamp_parsed").alias("cdc_timestamp"),
        col("order_doc.user_id").alias("user_id"),
        col("order_doc.product_id").alias("product_id"),
        col("order_doc.product_name").alias("product_name"),
        coalesce(col("order_doc.quantity"), lit(1)).alias("quantity"),
        coalesce(col("order_doc.unit_price"), lit(0.0)).alias("unit_price"),
        coalesce(col("order_doc.total_amount"), lit(0.0)).alias("total_amount"),
        coalesce(col("order_doc.status"), lit("unknown")).alias("order_status"),
        col("order_doc.payment_method").alias("payment_method"),
        col("order_doc.shipping_address").alias("shipping_address"),
        coalesce(
            to_timestamp(col("order_doc.created_at"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
            col("timestamp_parsed")
        ).alias("created_at"),
        coalesce(
            to_timestamp(col("order_doc.updated_at"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
            col("timestamp_parsed")
        ).alias("updated_at"),
        # Time dimension fields
        col("year"),
        col("quarter"),
        col("month"),
        col("week"),
        col("day"),
        col("hour"),
        col("minute"),
        col("day_of_week"),
        col("is_weekend"),
        col("etl_processed_at"),
    )
    
    return orders_transformed


def transform_devices(df: DataFrame) -> DataFrame:
    """
    Transform devices collection data.
    
    Args:
        df: Input DataFrame with devices CDC events
        
    Returns:
        Transformed DataFrame for device activity fact table
    """
    devices_df = df.filter(col("collection") == "devices")
    
    # Parse the data field (JSON string)
    devices_df = devices_df.withColumn(
        "full_document_json",
        F.get_json_object(col("data"), "$.full_document")
    )
    
    # Parse full_document JSON
    device_doc_schema = StructType([
        StructField("device_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("device_name", StringType(), True),
        StructField("manufacturer", StringType(), True),
        StructField("model", StringType(), True),
        StructField("os_version", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True),
    ])
    
    devices_df = devices_df.withColumn(
        "device_doc",
        from_json(col("full_document_json"), device_doc_schema)
    )
    
    # Extract fields and transform
    devices_transformed = devices_df.select(
        col("event_id").alias("activity_id"),
        coalesce(col("device_doc.device_id"), col("document_id")).alias("device_id"),
        col("operation").alias("cdc_operation"),
        col("timestamp_parsed").alias("cdc_timestamp"),
        col("device_doc.user_id").alias("user_id"),
        when(col("cdc_operation") == "INSERT", lit("device_registered"))
        .when(col("cdc_operation") == "UPDATE", lit("device_updated"))
        .when(col("cdc_operation") == "DELETE", lit("device_deleted"))
        .otherwise(coalesce(col("device_doc.device_type"), lit("unknown"))).alias("activity_type"),
        col("device_doc.device_name").alias("device_name"),
        col("device_doc.manufacturer").alias("manufacturer"),
        col("device_doc.model").alias("model"),
        col("device_doc.os_version").alias("os_version"),
        coalesce(
            to_timestamp(col("device_doc.created_at"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
            col("timestamp_parsed")
        ).alias("created_at"),
        # Time dimension fields
        col("year"),
        col("quarter"),
        col("month"),
        col("week"),
        col("day"),
        col("hour"),
        col("minute"),
        col("day_of_week"),
        col("is_weekend"),
        col("etl_processed_at"),
    ).withColumn(
        "activity_data",
        struct(
            col("device_name"),
            col("manufacturer"),
            col("model"),
            col("os_version")
        ).alias("activity_data")
    ).select(
        "activity_id",
        "device_id",
        "user_id",
        "activity_type",
        "activity_data",
        "created_at",
        "cdc_operation",
        "cdc_timestamp",
        "etl_processed_at"
    )
    
    return devices_transformed


def transform_user_activity(df: DataFrame) -> DataFrame:
    """
    Transform user_activity collection data.
    
    Args:
        df: Input DataFrame with user_activity CDC events
        
    Returns:
        Transformed DataFrame for user activity fact table
    """
    activity_df = df.filter(col("collection") == "user_activity")
    
    # Parse the data field (JSON string)
    activity_df = activity_df.withColumn(
        "full_document_json",
        F.get_json_object(col("data"), "$.full_document")
    )
    
    # Parse full_document JSON - activity_data is nested JSON
    activity_doc_schema = StructType([
        StructField("activity_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("activity_type", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("activity_data", StringType(), True),  # Keep as string, parse later if needed
        StructField("created_at", StringType(), True),
    ])
    
    activity_df = activity_df.withColumn(
        "activity_doc",
        from_json(col("full_document_json"), activity_doc_schema)
    )
    
    # Extract fields
    activity_transformed = activity_df.select(
        col("event_id").alias("activity_id"),
        col("operation").alias("cdc_operation"),
        col("timestamp_parsed").alias("cdc_timestamp"),
        col("activity_doc.user_id").alias("user_id"),
        col("activity_doc.activity_type").alias("activity_type"),
        col("activity_doc.session_id").alias("session_id"),
        col("activity_doc.activity_data").alias("activity_data"),  # Keep as JSON string
        coalesce(
            to_timestamp(col("activity_doc.created_at"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
            col("timestamp_parsed")
        ).alias("created_at"),
        # Time dimension fields
        col("year"),
        col("quarter"),
        col("month"),
        col("week"),
        col("day"),
        col("hour"),
        col("minute"),
        col("day_of_week"),
        col("is_weekend"),
        col("etl_processed_at"),
    ).select(
        "activity_id",
        "user_id",
        "activity_type",
        "activity_data",
        "session_id",
        "created_at",
        "cdc_operation",
        "cdc_timestamp",
        "etl_processed_at"
    )
    
    return activity_transformed


def deduplicate_events(df: DataFrame, watermark_duration: str = "1 hour") -> DataFrame:
    """
    Deduplicate events using watermarking and windowing.
    
    Args:
        df: Input DataFrame (should have timestamp_parsed column)
        watermark_duration: Watermark duration (e.g., "1 hour")
        
    Returns:
        Deduplicated DataFrame
    """
    # Add watermark for deduplication (use timestamp_parsed which is TimestampType)
    # Note: watermark must be applied before aggregation operations
    watermarked_df = df.withWatermark("timestamp_parsed", watermark_duration)
    
    # Deduplicate by event_id within watermark window
    # Using window and row_number for deduplication
    from pyspark.sql.window import Window
    
    window_spec = Window.partitionBy("event_id").orderBy(col("timestamp_parsed").desc())
    
    deduplicated_df = watermarked_df.withColumn(
        "row_num",
        F.row_number().over(window_spec)
    ).filter(col("row_num") == 1).drop("row_num")
    
    return deduplicated_df


def validate_schema(df: DataFrame, expected_schema: StructType) -> DataFrame:
    """
    Validate DataFrame schema against expected schema.
    
    Args:
        df: Input DataFrame
        expected_schema: Expected schema
        
    Returns:
        DataFrame with validated schema (malformed records filtered out)
    """
    # This is a simplified validation - in production, you'd want more robust validation
    try:
        # Try to cast to expected schema
        validated_df = df.select([
            col(field.name).cast(field.dataType).alias(field.name)
            for field in expected_schema.fields
            if field.name in df.columns
        ])
        return validated_df
    except Exception as e:
        logger.error("schema_validation_error", error=str(e))
        # Return empty DataFrame or handle error appropriately
        return df.limit(0)

