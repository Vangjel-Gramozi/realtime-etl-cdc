"""Data generator script to simulate continuous writes and updates to MongoDB."""
import time
import random
from datetime import datetime, timedelta
from pymongo import MongoClient
import structlog
from threading import Thread
import signal
import sys

from src.config.settings import settings
from src.utils.logging_config import get_logger

logger = get_logger(__name__)


class DataGenerator:
    """Generate continuous data for MongoDB collections."""
    
    def __init__(self, interval_seconds: float = 2.0):
        """
        Initialize data generator.
        
        Args:
            interval_seconds: Interval between data generation operations
        """
        self.interval_seconds = interval_seconds
        self.running = False
        self.client = MongoClient(settings.MONGO_URI)
        self.db = self.client[settings.MONGO_DATABASE]
        
        # Sample data
        self.users = [
            {"user_id": f"user_{i:03d}", "username": f"user{i}"}
            for i in range(1, 21)
        ]
        
        self.products = [
            {"product_id": "prod_001", "name": "Laptop", "price": 999.99},
            {"product_id": "prod_002", "name": "Mouse", "price": 29.99},
            {"product_id": "prod_003", "name": "Keyboard", "price": 79.99},
            {"product_id": "prod_004", "name": "Monitor", "price": 299.99},
            {"product_id": "prod_005", "name": "Headphones", "price": 149.99},
            {"product_id": "prod_006", "name": "Webcam", "price": 89.99},
            {"product_id": "prod_007", "name": "Microphone", "price": 129.99},
            {"product_id": "prod_008", "name": "Speaker", "price": 199.99},
        ]
        
        self.device_types = ["mobile", "tablet", "desktop", "laptop"]
        self.manufacturers = ["Apple", "Samsung", "Dell", "HP", "Lenovo", "Microsoft"]
        self.os_versions = ["iOS 17", "Android 14", "Windows 11", "macOS 14", "Linux"]
        self.activity_types = ["login", "logout", "page_view", "purchase", "search", "click", "scroll"]
        self.order_statuses = ["pending", "processing", "shipped", "delivered", "cancelled"]
        
        self.order_counter = 1000
        self.device_counter = 1000
        self.activity_counter = 1000
        
    def generate_order(self):
        """Generate a new order."""
        user = random.choice(self.users)
        product = random.choice(self.products)
        now = datetime.utcnow()
        
        order = {
            "order_id": f"order_{self.order_counter:04d}",
            "user_id": user["user_id"],
            "product_id": product["product_id"],
            "product_name": product["name"],
            "quantity": random.randint(1, 5),
            "unit_price": product["price"],
            "total_amount": product["price"] * random.randint(1, 5),
            "status": random.choice(["pending", "processing"]),
            "payment_method": random.choice(["credit_card", "debit_card", "paypal", "apple_pay"]),
            "shipping_address": f"{random.randint(100, 9999)} Main St, City, State {random.randint(10000, 99999)}",
            "created_at": now,
            "updated_at": now,
        }
        
        self.db["orders"].insert_one(order)
        self.order_counter += 1
        logger.info("order_generated", order_id=order["order_id"], user_id=user["user_id"])
        
    def update_order(self):
        """Update an existing order."""
        orders = list(self.db["orders"].find({"status": {"$in": ["pending", "processing"]}}).limit(10))
        if not orders:
            return
        
        order = random.choice(orders)
        new_status = random.choice(["processing", "shipped", "delivered", "cancelled"])
        
        update_result = self.db["orders"].update_one(
            {"order_id": order["order_id"]},
            {
                "$set": {
                    "status": new_status,
                    "updated_at": datetime.utcnow(),
                }
            }
        )
        
        if update_result.modified_count > 0:
            logger.info(
                "order_updated",
                order_id=order["order_id"],
                old_status=order["status"],
                new_status=new_status
            )
    
    def generate_device(self):
        """Generate a new device."""
        user = random.choice(self.users) if random.random() > 0.3 else None
        now = datetime.utcnow()
        
        device = {
            "device_id": f"device_{self.device_counter:04d}",
            "user_id": user["user_id"] if user else None,
            "device_type": random.choice(self.device_types),
            "device_name": f"{random.choice(self.manufacturers)} Device {self.device_counter}",
            "manufacturer": random.choice(self.manufacturers),
            "model": f"Model-{random.randint(1000, 9999)}",
            "os_version": random.choice(self.os_versions),
            "created_at": now,
            "updated_at": now,
            "is_active": True,
        }
        
        self.db["devices"].insert_one(device)
        self.device_counter += 1
        logger.info("device_generated", device_id=device["device_id"])
    
    def update_device(self):
        """Update an existing device."""
        devices = list(self.db["devices"].find({"is_active": True}).limit(10))
        if not devices:
            return
        
        device = random.choice(devices)
        
        update_result = self.db["devices"].update_one(
            {"device_id": device["device_id"]},
            {
                "$set": {
                    "os_version": random.choice(self.os_versions),
                    "updated_at": datetime.utcnow(),
                }
            }
        )
        
        if update_result.modified_count > 0:
            logger.info("device_updated", device_id=device["device_id"])
    
    def generate_user_activity(self):
        """Generate a new user activity."""
        user = random.choice(self.users)
        now = datetime.utcnow()
        
        activity = {
            "activity_id": f"activity_{self.activity_counter:04d}",
            "user_id": user["user_id"],
            "activity_type": random.choice(self.activity_types),
            "session_id": f"session_{random.randint(1000, 9999)}",
            "activity_data": {
                "page": f"/page/{random.randint(1, 20)}",
                "duration": random.randint(10, 600),
                "referrer": f"https://example.com/page/{random.randint(1, 5)}",
            },
            "created_at": now,
        }
        
        self.db["user_activity"].insert_one(activity)
        self.activity_counter += 1
        logger.info(
            "user_activity_generated",
            activity_id=activity["activity_id"],
            user_id=user["user_id"],
            activity_type=activity["activity_type"]
        )
    
    def delete_old_data(self):
        """Delete old data (simulate deletes for CDC)."""
        # Delete orders older than 30 days with cancelled status
        cutoff_date = datetime.utcnow() - timedelta(days=30)
        delete_result = self.db["orders"].delete_many({
            "status": "cancelled",
            "created_at": {"$lt": cutoff_date}
        })
        
        if delete_result.deleted_count > 0:
            logger.info("old_orders_deleted", count=delete_result.deleted_count)
    
    def run(self):
        """Run the data generator continuously."""
        self.running = True
        logger.info("data_generator_started", interval_seconds=self.interval_seconds)
        
        operations = [
            (self.generate_order, 0.3),
            (self.update_order, 0.2),
            (self.generate_device, 0.15),
            (self.update_device, 0.1),
            (self.generate_user_activity, 0.2),
            (self.delete_old_data, 0.05),
        ]
        
        while self.running:
            try:
                # Select operation based on weights
                operation, weight = random.choices(
                    operations,
                    weights=[w for _, w in operations]
                )[0]
                
                if random.random() < weight:
                    operation()
                
                time.sleep(self.interval_seconds)
            except Exception as e:
                logger.error("data_generation_error", error=str(e))
                time.sleep(self.interval_seconds)
    
    def stop(self):
        """Stop the data generator."""
        self.running = False
        self.client.close()
        logger.info("data_generator_stopped")


def main():
    """Main function to run the data generator."""
    generator = DataGenerator(interval_seconds=2.0)
    
    def signal_handler(sig, frame):
        logger.info("shutdown_signal_received")
        generator.stop()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        generator.run()
    except KeyboardInterrupt:
        generator.stop()


if __name__ == "__main__":
    main()

