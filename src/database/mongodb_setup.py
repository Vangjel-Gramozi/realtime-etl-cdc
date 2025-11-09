"""MongoDB setup script to initialize collections, indexes, and seed data."""
import time
from pymongo import MongoClient
from pymongo.errors import OperationFailure, ServerSelectionTimeoutError
import structlog

from src.config.settings import settings
from src.utils.logging_config import get_logger

logger = get_logger(__name__)


def wait_for_replica_set(client: MongoClient, max_retries: int = 30, delay: int = 2):
    """
    Wait for MongoDB replica set to be ready.
    
    Args:
        client: MongoDB client
        max_retries: Maximum number of retries
        delay: Delay between retries in seconds
    """
    for i in range(max_retries):
        try:
            status = client.admin.command("replSetGetStatus")
            if status.get("ok") == 1:
                logger.info("replica_set_ready", status=status.get("set"))
                return True
        except (OperationFailure, ServerSelectionTimeoutError) as e:
            logger.warning(
                "replica_set_not_ready",
                attempt=i + 1,
                max_retries=max_retries,
                error=str(e)
            )
            if i < max_retries - 1:
                time.sleep(delay)
    
    raise RuntimeError(f"Replica set not ready after {max_retries * delay} seconds")


def initialize_mongodb():
    """Initialize MongoDB database with collections, indexes, and initial data."""
    logger.info("initializing_mongodb", database=settings.MONGO_DATABASE)
    
    # Connect to MongoDB
    client = MongoClient(settings.MONGO_URI)
    db = client[settings.MONGO_DATABASE]
    
    # Wait for replica set to be ready
    try:
        wait_for_replica_set(client)
    except RuntimeError as e:
        logger.error("replica_set_timeout", error=str(e))
        logger.info("attempting_to_continue_without_replica_set_check")
    
    # Create collections
    collections = ["orders", "devices", "user_activity"]
    
    for collection_name in collections:
        if collection_name not in db.list_collection_names():
            db.create_collection(collection_name)
            logger.info("collection_created", collection=collection_name)
        else:
            logger.info("collection_exists", collection=collection_name)
    
    # Create indexes
    orders_collection = db["orders"]
    devices_collection = db["devices"]
    user_activity_collection = db["user_activity"]
    
    # Orders indexes
    orders_collection.create_index("user_id")
    orders_collection.create_index("order_id", unique=True)
    orders_collection.create_index("created_at")
    orders_collection.create_index("status")
    orders_collection.create_index([("user_id", 1), ("created_at", -1)])
    logger.info("indexes_created", collection="orders")
    
    # Devices indexes
    devices_collection.create_index("device_id", unique=True)
    devices_collection.create_index("user_id")
    devices_collection.create_index("device_type")
    devices_collection.create_index("created_at")
    logger.info("indexes_created", collection="devices")
    
    # User activity indexes
    user_activity_collection.create_index("user_id")
    user_activity_collection.create_index("activity_id", unique=True)
    user_activity_collection.create_index("created_at")
    user_activity_collection.create_index("activity_type")
    user_activity_collection.create_index([("user_id", 1), ("created_at", -1)])
    logger.info("indexes_created", collection="user_activity")
    
    # Seed initial data
    seed_initial_data(db)
    
    logger.info("mongodb_initialization_complete", database=settings.MONGO_DATABASE)
    client.close()


def seed_initial_data(db):
    """Seed initial data into MongoDB collections."""
    logger.info("seeding_initial_data")
    
    import random
    from datetime import datetime, timedelta
    
    # Sample users
    users = [
        {"user_id": f"user_{i:03d}", "username": f"user{i}", "email": f"user{i}@example.com"}
        for i in range(1, 11)
    ]
    
    # Sample products
    products = [
        {"product_id": "prod_001", "name": "Laptop", "category": "Electronics", "price": 999.99},
        {"product_id": "prod_002", "name": "Mouse", "category": "Electronics", "price": 29.99},
        {"product_id": "prod_003", "name": "Keyboard", "category": "Electronics", "price": 79.99},
        {"product_id": "prod_004", "name": "Monitor", "category": "Electronics", "price": 299.99},
        {"product_id": "prod_005", "name": "Headphones", "category": "Electronics", "price": 149.99},
    ]
    
    # Seed orders
    orders_collection = db["orders"]
    if orders_collection.count_documents({}) == 0:
        orders = []
        base_time = datetime.utcnow() - timedelta(days=7)
        
        for i in range(20):
            user = random.choice(users)
            product = random.choice(products)
            order_time = base_time + timedelta(hours=i * 2)
            
            order = {
                "order_id": f"order_{i+1:04d}",
                "user_id": user["user_id"],
                "product_id": product["product_id"],
                "product_name": product["name"],
                "quantity": random.randint(1, 5),
                "unit_price": product["price"],
                "total_amount": product["price"] * random.randint(1, 5),
                "status": random.choice(["pending", "completed", "shipped", "cancelled"]),
                "payment_method": random.choice(["credit_card", "debit_card", "paypal"]),
                "shipping_address": f"{random.randint(100, 9999)} Main St, City, State {random.randint(10000, 99999)}",
                "created_at": order_time,
                "updated_at": order_time,
            }
            orders.append(order)
        
        if orders:
            orders_collection.insert_many(orders)
            logger.info("orders_seeded", count=len(orders))
    
    # Seed devices
    devices_collection = db["devices"]
    if devices_collection.count_documents({}) == 0:
        devices = []
        device_types = ["mobile", "tablet", "desktop", "laptop"]
        manufacturers = ["Apple", "Samsung", "Dell", "HP", "Lenovo"]
        os_versions = ["iOS 17", "Android 14", "Windows 11", "macOS 14", "Linux"]
        
        base_time = datetime.utcnow() - timedelta(days=30)
        
        for i in range(15):
            user = random.choice(users) if random.random() > 0.3 else None
            device_time = base_time + timedelta(days=i * 2)
            
            device = {
                "device_id": f"device_{i+1:04d}",
                "user_id": user["user_id"] if user else None,
                "device_type": random.choice(device_types),
                "device_name": f"{random.choice(manufacturers)} Device {i+1}",
                "manufacturer": random.choice(manufacturers),
                "model": f"Model-{random.randint(1000, 9999)}",
                "os_version": random.choice(os_versions),
                "created_at": device_time,
                "updated_at": device_time,
                "is_active": random.random() > 0.2,
            }
            devices.append(device)
        
        if devices:
            devices_collection.insert_many(devices)
            logger.info("devices_seeded", count=len(devices))
    
    # Seed user activity
    user_activity_collection = db["user_activity"]
    if user_activity_collection.count_documents({}) == 0:
        activities = []
        activity_types = ["login", "logout", "page_view", "purchase", "search", "click"]
        
        base_time = datetime.utcnow() - timedelta(hours=24)
        
        for i in range(30):
            user = random.choice(users)
            activity_time = base_time + timedelta(minutes=i * 30)
            
            activity = {
                "activity_id": f"activity_{i+1:04d}",
                "user_id": user["user_id"],
                "activity_type": random.choice(activity_types),
                "session_id": f"session_{random.randint(1000, 9999)}",
                "activity_data": {
                    "page": f"/page/{random.randint(1, 10)}",
                    "duration": random.randint(10, 600),
                },
                "created_at": activity_time,
            }
            activities.append(activity)
        
        if activities:
            user_activity_collection.insert_many(activities)
            logger.info("user_activity_seeded", count=len(activities))
    
    logger.info("initial_data_seeding_complete")


if __name__ == "__main__":
    initialize_mongodb()

