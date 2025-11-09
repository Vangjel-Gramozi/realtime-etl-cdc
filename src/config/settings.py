"""Centralized configuration management."""
import os
from typing import Optional
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()


class Settings:
    """Application settings loaded from environment variables."""
    
    # MongoDB Configuration
    MONGO_USER: str = os.getenv("MONGO_USER", "admin")
    MONGO_PASSWORD: str = os.getenv("MONGO_PASSWORD", "admin123")
    MONGO_HOST: str = os.getenv("MONGO_HOST", "mongodb")
    MONGO_PORT: int = int(os.getenv("MONGO_PORT", "27017"))  # Default matches docker-compose port mapping
    MONGO_DATABASE: str = os.getenv("MONGO_DAMongoNetworkError: getaddrinfo ENOTFOUND mongodbTABASE", "etl_source")
    MONGO_REPLICA_SET: str = os.getenv("MONGO_REPLICA_SET", "rs0")
    
    @property
    def MONGO_URI(self) -> str:
        """Get MongoDB connection URI."""
        return (
            f"mongodb://{self.MONGO_USER}:{self.MONGO_PASSWORD}@"
            f"{self.MONGO_HOST}:{self.MONGO_PORT}/{self.MONGO_DATABASE}?"
            f"replicaSet={self.MONGO_REPLICA_SET}&authSource=admin"
        )
    
    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    KAFKA_TOPIC_CDC_EVENTS: str = os.getenv("KAFKA_TOPIC_CDC_EVENTS", "cdc_events")
    KAFKA_CONSUMER_GROUP: str = os.getenv("KAFKA_CONSUMER_GROUP", "spark_consumer_group")
    
    # PostgreSQL Configuration
    POSTGRES_USER: str = os.getenv("POSTGRES_USER", "postgres")
    POSTGRES_PASSWORD: str = os.getenv("POSTGRES_PASSWORD", "postgres123")
    POSTGRES_HOST: str = os.getenv("POSTGRES_HOST", "postgres")
    POSTGRES_PORT: int = int(os.getenv("POSTGRES_PORT", "5432"))
    POSTGRES_DB: str = os.getenv("POSTGRES_DB", "warehouse")
    
    @property
    def POSTGRES_URI(self) -> str:
        """Get PostgreSQL connection URI."""
        return (
            f"postgresql://{self.POSTGRES_USER}:{self.POSTGRES_PASSWORD}@"
            f"{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )
    
    # Spark Configuration
    SPARK_APP_NAME: str = os.getenv("SPARK_APP_NAME", "realtime-etl-cdc")
    SPARK_MASTER: str = os.getenv("SPARK_MASTER", "local[*]")
    SPARK_CHECKPOINT_LOCATION: str = os.getenv("SPARK_CHECKPOINT_LOCATION", "./checkpoints")
    
    # Logging Configuration
    LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO")
    LOG_FORMAT: str = os.getenv("LOG_FORMAT", "json")
    
    # Application Configuration
    CDC_BATCH_SIZE: int = int(os.getenv("CDC_BATCH_SIZE", "100"))
    CDC_POLL_INTERVAL_MS: int = int(os.getenv("CDC_POLL_INTERVAL_MS", "1000"))
    SPARK_BATCH_INTERVAL_SECONDS: int = int(os.getenv("SPARK_BATCH_INTERVAL_SECONDS", "10"))


# Global settings instance
settings = Settings()

