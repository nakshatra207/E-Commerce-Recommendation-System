"""
Spark session manager for the e-commerce recommendation system.
Handles Spark session lifecycle and configuration.
"""

import os
import logging
from typing import Optional
from pyspark.sql import SparkSession
from pyspark.conf import SparkConf
import asyncio

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SparkManager:
    """Manages Spark session for the recommendation system."""
    
    def __init__(self, app_name: str = "ECommerceRecommendation"):
        self.app_name = app_name
        self.spark_session: Optional[SparkSession] = None
        self.is_initialized = False
        
    async def initialize(self) -> None:
        """Initialize Spark session with appropriate configuration."""
        if self.is_initialized:
            logger.warning("Spark session already initialized")
            return
            
        try:
            logger.info("Initializing Spark session...")
            
            # Create Spark configuration
            conf = self._create_spark_conf()
            
            # Create Spark session
            self.spark_session = SparkSession.builder \
                .appName(self.app_name) \
                .config(conf=conf) \
                .getOrCreate()
            
            # Set log level
            self.spark_session.sparkContext.setLogLevel("WARN")
            
            self.is_initialized = True
            logger.info("Spark session initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Spark session: {e}")
            raise
    
    def _create_spark_conf(self) -> SparkConf:
        """Create Spark configuration for recommendation system."""
        conf = SparkConf()
        
        # Basic configuration
        conf.set("spark.app.name", self.app_name)
        conf.set("spark.sql.adaptive.enabled", "true")
        conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        
        # Memory configuration
        conf.set("spark.driver.memory", "4g")
        conf.set("spark.driver.cores", "4")
        conf.set("spark.executor.memory", "8g")
        conf.set("spark.executor.cores", "8")
        conf.set("spark.executor.instances", "4")
        
        # Dynamic allocation
        conf.set("spark.dynamicAllocation.enabled", "true")
        conf.set("spark.dynamicAllocation.minExecutors", "2")
        conf.set("spark.dynamicAllocation.maxExecutors", "10")
        conf.set("spark.dynamicAllocation.initialExecutors", "4")
        
        # Serialization
        conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        conf.set("spark.kryo.registrationRequired", "false")
        
        # Shuffle configuration
        conf.set("spark.shuffle.service.enabled", "true")
        conf.set("spark.shuffle.compress", "true")
        conf.set("spark.shuffle.spill.compress", "true")
        conf.set("spark.shuffle.file.buffer.kb", "32")
        
        # Network configuration
        conf.set("spark.network.timeout", "300s")
        conf.set("spark.rpc.askTimeout", "300s")
        conf.set("spark.rpc.lookupTimeout", "120s")
        
        # SQL configuration
        conf.set("spark.sql.inMemoryColumnarStorage.compressed", "true")
        conf.set("spark.sql.inMemoryColumnarStorage.batchSize", "10000")
        conf.set("spark.sql.parquet.compression.codec", "snappy")
        conf.set("spark.sql.parquet.binaryAsString", "true")
        
        # MLlib configuration
        conf.set("spark.ml.feature.maxBins", "1000")
        conf.set("spark.ml.feature.thresholdCol", "threshold")
        conf.set("spark.ml.feature.inputCol", "features")
        conf.set("spark.ml.feature.outputCol", "prediction")
        
        # Checkpointing for streaming
        conf.set("spark.streaming.backpressure.enabled", "true")
        conf.set("spark.streaming.receiver.maxRate", "1000")
        conf.set("spark.streaming.stopGracefullyOnShutdown", "true")
        
        # Hadoop configuration
        conf.set("hadoop.home.dir", "/opt/hadoop")
        conf.set("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000")
        
        return conf
    
    def get_spark_session(self) -> SparkSession:
        """Get the current Spark session."""
        if not self.is_initialized or self.spark_session is None:
            raise RuntimeError("Spark session not initialized. Call initialize() first.")
        return self.spark_session
    
    async def cleanup(self) -> None:
        """Clean up Spark session."""
        if self.spark_session and self.is_initialized:
            try:
                logger.info("Stopping Spark session...")
                self.spark_session.stop()
                self.spark_session = None
                self.is_initialized = False
                logger.info("Spark session stopped successfully")
            except Exception as e:
                logger.error(f"Error stopping Spark session: {e}")
    
    def is_healthy(self) -> bool:
        """Check if Spark session is healthy."""
        if not self.is_initialized or self.spark_session is None:
            return False
        
        try:
            # Try a simple operation to check if session is alive
            self.spark_session.sql("SELECT 1").collect()
            return True
        except Exception as e:
            logger.error(f"Spark session health check failed: {e}")
            return False
    
    def get_session_info(self) -> dict:
        """Get information about the current Spark session."""
        if not self.is_initialized or self.spark_session is None:
            return {"status": "not_initialized"}
        
        try:
            sc = self.spark_session.sparkContext
            
            return {
                "status": "active",
                "app_name": sc.appName,
                "app_id": sc.applicationId,
                "version": sc.version,
                "master": sc.master,
                "default_parallelism": sc.defaultParallelism,
                "executor_memory": sc._conf.get("spark.executor.memory", "unknown"),
                "driver_memory": sc._conf.get("spark.driver.memory", "unknown"),
                "ui_web_url": sc.uiWebUrl
            }
        except Exception as e:
            logger.error(f"Error getting session info: {e}")
            return {"status": "error", "error": str(e)}
