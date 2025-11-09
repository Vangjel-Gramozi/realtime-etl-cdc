"""PostgreSQL sink for writing transformed data from Spark."""
import psycopg2
from psycopg2 import pool, sql
from psycopg2.extras import execute_batch, Json
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
from pyspark.sql import DataFrame
from typing import Dict, Any, List, Optional
import structlog
import json
from datetime import datetime

from src.config.settings import settings
from src.utils.logging_config import get_logger

logger = get_logger(__name__)


# Connection pool for PostgreSQL
connection_pool: Optional[pool.ThreadedConnectionPool] = None


def get_connection_pool():
    """Get or create PostgreSQL connection pool."""
    global connection_pool
    
    if connection_pool is None:
        connection_pool = psycopg2.pool.ThreadedConnectionPool(
            minconn=1,
            maxconn=10,
            host=settings.POSTGRES_HOST,
            port=settings.POSTGRES_PORT,
            user=settings.POSTGRES_USER,
            password=settings.POSTGRES_PASSWORD,
            database=settings.POSTGRES_DB
        )
        logger.info("postgres_connection_pool_created")
    
    return connection_pool


def get_or_create_time_id(conn, timestamp: datetime) -> int:
    """
    Get or create time dimension entry.
    
    Args:
        conn: PostgreSQL connection
        timestamp: Timestamp to get/create
        
    Returns:
        Time ID
    """
    cursor = conn.cursor()
    
    try:
        # Call the PostgreSQL function
        cursor.execute(
            "SELECT get_or_create_time_id(%s)",
            (timestamp,)
        )
        time_id = cursor.fetchone()[0]
        conn.commit()
        return time_id
    except Exception as e:
        conn.rollback()
        logger.error("get_time_id_error", error=str(e), timestamp=timestamp)
        raise
    finally:
        cursor.close()


def upsert_dimension(
    conn,
    table_name: str,
    record: Dict[str, Any],
    primary_key: str,
    update_fields: List[str]
):
    """
    Upsert record into dimension table.
    
    Args:
        conn: PostgreSQL connection
        table_name: Dimension table name
        record: Record to upsert
        primary_key: Primary key field name
        update_fields: Fields to update on conflict
    """
    cursor = conn.cursor()
    
    try:
        # Build INSERT ... ON CONFLICT ... DO UPDATE query
        columns = list(record.keys())
        values = [record[col] for col in columns]
        
        # Create placeholders
        placeholders = ", ".join(["%s"] * len(values))
        column_names = ", ".join(columns)
        
        # Build update clause
        update_clause = ", ".join([f"{field} = EXCLUDED.{field}" for field in update_fields])
        update_clause += ", etl_updated_at = CURRENT_TIMESTAMP"
        
        query = f"""
            INSERT INTO {table_name} ({column_names})
            VALUES ({placeholders})
            ON CONFLICT ({primary_key}) DO UPDATE SET
                {update_clause}
        """
        
        cursor.execute(query, values)
        conn.commit()
        
    except Exception as e:
        conn.rollback()
        logger.error(
            "dimension_upsert_error",
            table=table_name,
            record=record,
            error=str(e)
        )
        raise
    finally:
        cursor.close()


def upsert_fact_orders(conn, df_rows: List[Dict[str, Any]]):
    """
    Upsert orders fact table records.
    
    Args:
        conn: PostgreSQL connection
        df_rows: List of row dictionaries from DataFrame
    """
    cursor = conn.cursor()
    
    try:
        for row in df_rows:
            # Get or create time dimension
            timestamp = row.get("created_at") or datetime.utcnow()
            time_id = get_or_create_time_id(conn, timestamp)
            
            # Upsert user dimension
            if row.get("user_id"):
                user_record = {
                    "user_id": row["user_id"],
                    "etl_updated_at": datetime.utcnow()
                }
                upsert_dimension(conn, "dim_user", user_record, "user_id", ["etl_updated_at"])
            
            # Upsert product dimension
            if row.get("product_id"):
                product_record = {
                    "product_id": row["product_id"],
                    "product_name": row.get("product_name"),
                    "price": row.get("unit_price"),
                    "etl_updated_at": datetime.utcnow()
                }
                upsert_dimension(
                    conn, "dim_product", product_record, "product_id",
                    ["product_name", "price", "etl_updated_at"]
                )
            
            # Upsert fact record
            fact_record = {
                "order_id": row["order_id"],
                "user_id": row.get("user_id"),
                "product_id": row.get("product_id"),
                "time_id": time_id,
                "quantity": row.get("quantity", 1),
                "unit_price": row.get("unit_price", 0.0),
                "total_amount": row.get("total_amount", 0.0),
                "order_status": row.get("order_status", "unknown"),
                "payment_method": row.get("payment_method"),
                "shipping_address": row.get("shipping_address"),
                "created_at": row.get("created_at") or datetime.utcnow(),
                "updated_at": row.get("updated_at") or datetime.utcnow(),
                "cdc_operation": row.get("cdc_operation", "INSERT"),
                "cdc_timestamp": row.get("cdc_timestamp") or datetime.utcnow(),
            }
            
            # Handle DELETE operations
            if row.get("cdc_operation") == "DELETE":
                cursor.execute(
                    "DELETE FROM fact_orders WHERE order_id = %s",
                    (fact_record["order_id"],)
                )
            else:
                # Upsert fact record
                cursor.execute("""
                    INSERT INTO fact_orders (
                        order_id, user_id, product_id, time_id, quantity,
                        unit_price, total_amount, order_status, payment_method,
                        shipping_address, created_at, updated_at, cdc_operation, cdc_timestamp
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    ) ON CONFLICT (order_id) DO UPDATE SET
                        user_id = EXCLUDED.user_id,
                        product_id = EXCLUDED.product_id,
                        time_id = EXCLUDED.time_id,
                        quantity = EXCLUDED.quantity,
                        unit_price = EXCLUDED.unit_price,
                        total_amount = EXCLUDED.total_amount,
                        order_status = EXCLUDED.order_status,
                        payment_method = EXCLUDED.payment_method,
                        shipping_address = EXCLUDED.shipping_address,
                        updated_at = EXCLUDED.updated_at,
                        cdc_operation = EXCLUDED.cdc_operation,
                        cdc_timestamp = EXCLUDED.cdc_timestamp,
                        etl_processed_at = CURRENT_TIMESTAMP
                """, (
                    fact_record["order_id"],
                    fact_record["user_id"],
                    fact_record["product_id"],
                    fact_record["time_id"],
                    fact_record["quantity"],
                    fact_record["unit_price"],
                    fact_record["total_amount"],
                    fact_record["order_status"],
                    fact_record["payment_method"],
                    fact_record["shipping_address"],
                    fact_record["created_at"],
                    fact_record["updated_at"],
                    fact_record["cdc_operation"],
                    fact_record["cdc_timestamp"],
                ))
        
        conn.commit()
        logger.info("fact_orders_upserted", count=len(df_rows))
        
    except Exception as e:
        conn.rollback()
        logger.error("fact_orders_upsert_error", error=str(e), count=len(df_rows))
        raise
    finally:
        cursor.close()


def upsert_fact_device_activity(conn, df_rows: List[Dict[str, Any]]):
    """
    Upsert device activity fact table records.
    
    Args:
        conn: PostgreSQL connection
        df_rows: List of row dictionaries from DataFrame
    """
    cursor = conn.cursor()
    
    try:
        for row in df_rows:
            # Get or create time dimension
            timestamp = row.get("created_at") or datetime.utcnow()
            time_id = get_or_create_time_id(conn, timestamp)
            
            # Upsert device dimension
            if row.get("device_id"):
                device_record = {
                    "device_id": row["device_id"],
                    "device_type": row.get("activity_type"),  # Simplified
                    "etl_updated_at": datetime.utcnow()
                }
                upsert_dimension(
                    conn, "dim_device", device_record, "device_id",
                    ["device_type", "etl_updated_at"]
                )
            
            # Upsert user dimension
            if row.get("user_id"):
                user_record = {
                    "user_id": row["user_id"],
                    "etl_updated_at": datetime.utcnow()
                }
                upsert_dimension(conn, "dim_user", user_record, "user_id", ["etl_updated_at"])
            
            # Handle activity_data (JSON)
            activity_data = row.get("activity_data")
            if isinstance(activity_data, dict):
                activity_data_json = Json(activity_data)
            elif activity_data is not None:
                activity_data_json = Json(json.loads(str(activity_data)))
            else:
                activity_data_json = None
            
            # Handle DELETE operations
            if row.get("cdc_operation") == "DELETE":
                cursor.execute(
                    "DELETE FROM fact_device_activity WHERE activity_id = %s",
                    (row["activity_id"],)
                )
            else:
                # Upsert fact record
                cursor.execute("""
                    INSERT INTO fact_device_activity (
                        activity_id, device_id, user_id, time_id, activity_type,
                        activity_data, created_at, cdc_operation, cdc_timestamp
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s
                    ) ON CONFLICT (activity_id) DO UPDATE SET
                        device_id = EXCLUDED.device_id,
                        user_id = EXCLUDED.user_id,
                        time_id = EXCLUDED.time_id,
                        activity_type = EXCLUDED.activity_type,
                        activity_data = EXCLUDED.activity_data,
                        created_at = EXCLUDED.created_at,
                        cdc_operation = EXCLUDED.cdc_operation,
                        cdc_timestamp = EXCLUDED.cdc_timestamp,
                        etl_processed_at = CURRENT_TIMESTAMP
                """, (
                    row["activity_id"],
                    row.get("device_id"),
                    row.get("user_id"),
                    time_id,
                    row.get("activity_type"),
                    activity_data_json,
                    row.get("created_at") or datetime.utcnow(),
                    row.get("cdc_operation", "INSERT"),
                    row.get("cdc_timestamp") or datetime.utcnow(),
                ))
        
        conn.commit()
        logger.info("fact_device_activity_upserted", count=len(df_rows))
        
    except Exception as e:
        conn.rollback()
        logger.error("fact_device_activity_upsert_error", error=str(e), count=len(df_rows))
        raise
    finally:
        cursor.close()


def upsert_fact_user_activity(conn, df_rows: List[Dict[str, Any]]):
    """
    Upsert user activity fact table records.
    
    Args:
        conn: PostgreSQL connection
        df_rows: List of row dictionaries from DataFrame
    """
    cursor = conn.cursor()
    
    try:
        for row in df_rows:
            # Get or create time dimension
            timestamp = row.get("created_at") or datetime.utcnow()
            time_id = get_or_create_time_id(conn, timestamp)
            
            # Upsert user dimension
            if row.get("user_id"):
                user_record = {
                    "user_id": row["user_id"],
                    "etl_updated_at": datetime.utcnow()
                }
                upsert_dimension(conn, "dim_user", user_record, "user_id", ["etl_updated_at"])
            
            # Handle activity_data (JSON)
            activity_data = row.get("activity_data")
            if isinstance(activity_data, dict):
                activity_data_json = Json(activity_data)
            elif activity_data is not None:
                activity_data_json = Json(json.loads(str(activity_data)))
            else:
                activity_data_json = None
            
            # Handle DELETE operations
            if row.get("cdc_operation") == "DELETE":
                cursor.execute(
                    "DELETE FROM fact_user_activity WHERE activity_id = %s",
                    (row["activity_id"],)
                )
            else:
                # Upsert fact record
                cursor.execute("""
                    INSERT INTO fact_user_activity (
                        activity_id, user_id, time_id, activity_type,
                        activity_data, session_id, device_id, created_at,
                        cdc_operation, cdc_timestamp
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    ) ON CONFLICT (activity_id) DO UPDATE SET
                        user_id = EXCLUDED.user_id,
                        time_id = EXCLUDED.time_id,
                        activity_type = EXCLUDED.activity_type,
                        activity_data = EXCLUDED.activity_data,
                        session_id = EXCLUDED.session_id,
                        device_id = EXCLUDED.device_id,
                        created_at = EXCLUDED.created_at,
                        cdc_operation = EXCLUDED.cdc_operation,
                        cdc_timestamp = EXCLUDED.cdc_timestamp,
                        etl_processed_at = CURRENT_TIMESTAMP
                """, (
                    row["activity_id"],
                    row.get("user_id"),
                    time_id,
                    row.get("activity_type"),
                    activity_data_json,
                    row.get("session_id"),
                    row.get("device_id"),
                    row.get("created_at") or datetime.utcnow(),
                    row.get("cdc_operation", "INSERT"),
                    row.get("cdc_timestamp") or datetime.utcnow(),
                ))
        
        conn.commit()
        logger.info("fact_user_activity_upserted", count=len(df_rows))
        
    except Exception as e:
        conn.rollback()
        logger.error("fact_user_activity_upsert_error", error=str(e), count=len(df_rows))
        raise
    finally:
        cursor.close()


def write_to_postgres(df: DataFrame, table_name: str, batch_id: int):
    """
    Write DataFrame to PostgreSQL table.
    
    This function is called by Spark's foreachBatch for each micro-batch.
    
    Args:
        df: Spark DataFrame
        table_name: Target table name
        batch_id: Batch ID from Spark
    """
    if df.isEmpty():
        logger.debug("empty_dataframe", table=table_name, batch_id=batch_id)
        return
    
    # Get connection from pool
    pool = get_connection_pool()
    conn = None
    
    try:
        conn = pool.getconn()
        
        # Convert DataFrame rows to list of dictionaries
        # Using collect() is acceptable for micro-batches
        rows = df.collect()
        df_rows = [row.asDict() for row in rows]
        
        # Upsert based on table name
        if table_name == "fact_orders":
            upsert_fact_orders(conn, df_rows)
        elif table_name == "fact_device_activity":
            upsert_fact_device_activity(conn, df_rows)
        elif table_name == "fact_user_activity":
            upsert_fact_user_activity(conn, df_rows)
        else:
            logger.error("unknown_table_name", table=table_name)
            raise ValueError(f"Unknown table name: {table_name}")
        
        logger.info("batch_written", table=table_name, batch_id=batch_id, count=len(df_rows))
        
    except Exception as e:
        logger.error(
            "write_to_postgres_error",
            table=table_name,
            batch_id=batch_id,
            error=str(e),
            exc_info=True
        )
        raise
    finally:
        if conn:
            pool.putconn(conn)

