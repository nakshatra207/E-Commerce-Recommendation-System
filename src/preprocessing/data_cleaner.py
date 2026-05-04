"""
Data preprocessing module for e-commerce recommendation system.
Handles cleaning and transformation of user interaction and product data.
"""

import pandas as pd
import numpy as np
from pyspark.sql import SparkSession, functions as F, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, TimestampType
from typing import Dict, List, Optional
import logging
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DataCleaner:
    """Main class for data cleaning and preprocessing."""
    
    def __init__(self, spark_session: SparkSession):
        self.spark = spark_session
        self.user_interaction_schema = StructType([
            StructField("user_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("interaction_type", StringType(), False),
            StructField("rating", FloatType(), True),
            StructField("timestamp", TimestampType(), False),
            StructField("session_id", StringType(), True),
            StructField("device_type", StringType(), True),
            StructField("price", FloatType(), True)
        ])
        
        self.product_schema = StructType([
            StructField("product_id", StringType(), False),
            StructField("category", StringType(), False),
            StructField("subcategory", StringType(), True),
            StructField("brand", StringType(), True),
            StructField("price", FloatType(), True),
            StructField("description", StringType(), True),
            StructField("features", StringType(), True),
            StructField("created_at", TimestampType(), True)
        ])
    
    def clean_user_interactions(self, input_path: str, output_path: str) -> None:
        """
        Clean and preprocess user interaction data.
        
        Args:
            input_path: Path to raw interaction data
            output_path: Path to save cleaned data
        """
        logger.info(f"Starting to clean user interactions from {input_path}")
        
        # Load raw data
        try:
            df = self.spark.read.csv(
                input_path,
                header=True,
                schema=self.user_interaction_schema,
                mode="DROPMALFORMED"
            )
        except Exception as e:
            logger.error(f"Error loading data from {input_path}: {e}")
            raise
        
        # Data cleaning steps
        logger.info("Applying data cleaning transformations...")
        
        # 1. Remove duplicates
        df = df.dropDuplicates(['user_id', 'product_id', 'timestamp', 'interaction_type'])
        
        # 2. Handle missing values
        df = self._handle_missing_interactions(df)
        
        # 3. Filter invalid interactions
        df = self._filter_invalid_interactions(df)
        
        # 4. Standardize interaction types
        df = self._standardize_interaction_types(df)
        
        # 5. Add derived features
        df = self._add_interaction_features(df)
        
        # 6. Remove outliers
        df = self._remove_interaction_outliers(df)
        
        # Save cleaned data
        logger.info(f"Saving cleaned data to {output_path}")
        df.write.parquet(output_path, mode="overwrite")
        
        # Print statistics
        self._print_interaction_stats(df)
    
    def clean_product_data(self, input_path: str, output_path: str) -> None:
        """
        Clean and preprocess product data.
        
        Args:
            input_path: Path to raw product data
            output_path: Path to save cleaned data
        """
        logger.info(f"Starting to clean product data from {input_path}")
        
        # Load raw data
        try:
            df = self.spark.read.csv(
                input_path,
                header=True,
                schema=self.product_schema,
                mode="DROPMALFORMED"
            )
        except Exception as e:
            logger.error(f"Error loading product data from {input_path}: {e}")
            raise
        
        # Data cleaning steps
        logger.info("Applying product data cleaning transformations...")
        
        # 1. Remove duplicates
        df = df.dropDuplicates(['product_id'])
        
        # 2. Handle missing values
        df = self._handle_missing_products(df)
        
        # 3. Standardize text fields
        df = self._standardize_text_fields(df)
        
        # 4. Add derived features
        df = self._add_product_features(df)
        
        # 5. Remove outliers
        df = self._remove_product_outliers(df)
        
        # Save cleaned data
        logger.info(f"Saving cleaned product data to {output_path}")
        df.write.parquet(output_path, mode="overwrite")
        
        # Print statistics
        self._print_product_stats(df)
    
    def _handle_missing_interactions(self, df) -> DataFrame:
        """Handle missing values in interaction data."""
        # Fill missing ratings with median for each interaction type
        median_ratings = df.groupBy("interaction_type").agg(
            F.expr("percentile_approx(rating, 0.5)").alias("median_rating")
        )
        
        df = df.join(median_ratings, on="interaction_type", how="left")
        df = df.withColumn(
            "rating",
            F.when(F.col("rating").isNull(), F.col("median_rating"))
            .otherwise(F.col("rating"))
        ).drop("median_rating")
        
        # Fill missing device_type with 'unknown'
        df = df.fillna({"device_type": "unknown", "session_id": "no_session"})
        
        return df
    
    def _filter_invalid_interactions(self, df) -> DataFrame:
        """Filter out invalid or suspicious interactions."""
        # Remove interactions with invalid timestamps
        current_time = datetime.now()
        df = df.filter(
            (F.col("timestamp") <= F.lit(current_time)) &
            (F.col("timestamp") >= F.lit(current_time - timedelta(days=365)))
        )
        
        # Remove interactions with invalid ratings
        df = df.filter(
            (F.col("rating").isNull()) |
            ((F.col("rating") >= 1) & (F.col("rating") <= 5))
        )
        
        # Remove interactions with invalid prices
        df = df.filter(
            (F.col("price").isNull()) |
            (F.col("price") > 0)
        )
        
        return df
    
    def _standardize_interaction_types(self, df) -> DataFrame:
        """Standardize interaction type names."""
        interaction_mapping = {
            "view": "view",
            "click": "click",
            "purchase": "purchase",
            "add_to_cart": "cart",
            "wishlist": "wishlist",
            "review": "review",
            "rating": "rating"
        }
        
        # Create mapping expression
        mapping_expr = F.create_map([F.lit(k) for k in interaction_mapping.keys()] + 
                                   [F.lit(v) for v in interaction_mapping.values()])
        
        df = df.withColumn(
            "interaction_type",
            F.coalesce(mapping_expr[F.col("interaction_type")], F.lit("other"))
        )
        
        return df
    
    def _add_interaction_features(self, df) -> DataFrame:
        """Add derived features to interaction data."""
        # Add time-based features
        df = df.withColumn("hour", F.hour("timestamp"))
        df = df.withColumn("day_of_week", F.dayofweek("timestamp"))
        df = df.withColumn("is_weekend", F.when(F.col("day_of_week").isin([1, 7]), 1).otherwise(0))
        
        # Add interaction weight based on type
        interaction_weights = {
            "view": 1.0,
            "click": 2.0,
            "cart": 3.0,
            "wishlist": 2.5,
            "purchase": 5.0,
            "review": 4.0,
            "rating": 3.5,
            "other": 1.0
        }
        
        weight_expr = F.create_map([F.lit(k) for k in interaction_weights.keys()] + 
                                  [F.lit(v) for v in interaction_weights.values()])
        
        df = df.withColumn("interaction_weight", weight_expr[F.col("interaction_type")])
        
        # Add normalized rating
        df = df.withColumn("normalized_rating", F.col("rating") / 5.0)
        
        return df
    
    def _remove_interaction_outliers(self, df) -> DataFrame:
        """Remove outliers from interaction data."""
        # Remove users with too many interactions (potential bots)
        user_interaction_counts = df.groupBy("user_id").count()
        threshold = user_interaction_counts.approxQuantile("count", [0.99], 0.01)[0]
        
        normal_users = user_interaction_counts.filter(F.col("count") <= threshold)
        df = df.join(normal_users.select("user_id"), on="user_id", how="inner")
        
        return df
    
    def _handle_missing_products(self, df) -> DataFrame:
        """Handle missing values in product data."""
        # Fill missing categorical values
        df = df.fillna({
            "subcategory": "unknown",
            "brand": "unknown",
            "description": "No description available",
            "features": "No features listed"
        })
        
        # Fill missing prices with median for each category
        median_prices = df.groupBy("category").agg(
            F.expr("percentile_approx(price, 0.5)").alias("median_price")
        )
        
        df = df.join(median_prices, on="category", how="left")
        df = df.withColumn(
            "price",
            F.when(F.col("price").isNull(), F.col("median_price"))
            .otherwise(F.col("price"))
        ).drop("median_price")
        
        return df
    
    def _standardize_text_fields(self, df) -> DataFrame:
        """Standardize text fields in product data."""
        # Convert text fields to lowercase and trim
        text_columns = ["category", "subcategory", "brand", "description", "features"]
        
        for col_name in text_columns:
            df = df.withColumn(
                col_name,
                F.lower(F.trim(F.col(col_name)))
            )
        
        return df
    
    def _add_product_features(self, df) -> DataFrame:
        """Add derived features to product data."""
        # Add price categories
        price_quantiles = df.approxQuantile("price", [0.25, 0.5, 0.75], 0.01)
        
        df = df.withColumn(
            "price_category",
            F.when(F.col("price") <= price_quantiles[0], "low")
            .when(F.col("price") <= price_quantiles[1], "medium")
            .when(F.col("price") <= price_quantiles[2], "high")
            .otherwise("premium")
        )
        
        # Add text length features
        df = df.withColumn("description_length", F.length("description"))
        df = df.withColumn("features_length", F.length("features"))
        
        return df
    
    def _remove_product_outliers(self, df) -> DataFrame:
        """Remove outliers from product data."""
        # Remove products with extreme prices
        price_stats = df.select(
            F.expr("percentile_approx(price, 0.01)").alias("p1"),
            F.expr("percentile_approx(price, 0.99)").alias("p99")
        ).collect()[0]
        
        df = df.filter(
            (F.col("price") >= price_stats["p1"]) &
            (F.col("price") <= price_stats["p99"])
        )
        
        return df
    
    def _print_interaction_stats(self, df) -> None:
        """Print statistics about cleaned interaction data."""
        logger.info("=== Interaction Data Statistics ===")
        logger.info(f"Total interactions: {df.count():,}")
        
        interaction_counts = df.groupBy("interaction_type").count().orderBy(F.desc("count"))
        logger.info("Interaction types:")
        for row in interaction_counts.collect():
            logger.info(f"  {row.interaction_type}: {row.count:,}")
        
        user_count = df.select("user_id").distinct().count()
        product_count = df.select("product_id").distinct().count()
        logger.info(f"Unique users: {user_count:,}")
        logger.info(f"Unique products: {product_count:,}")
    
    def _print_product_stats(self, df) -> None:
        """Print statistics about cleaned product data."""
        logger.info("=== Product Data Statistics ===")
        logger.info(f"Total products: {df.count():,}")
        
        category_counts = df.groupBy("category").count().orderBy(F.desc("count"))
        logger.info("Top categories:")
        for row in category_counts.limit(10).collect():
            logger.info(f"  {row.category}: {row.count:,}")
        
        price_stats = df.select(
            F.mean("price").alias("avg_price"),
            F.expr("percentile_approx(price, 0.5)").alias("median_price"),
            F.min("price").alias("min_price"),
            F.max("price").alias("max_price")
        ).collect()[0]
        
        logger.info(f"Price statistics:")
        logger.info(f"  Average: ${price_stats['avg_price']:.2f}")
        logger.info(f"  Median: ${price_stats['median_price']:.2f}")
        logger.info(f"  Range: ${price_stats['min_price']:.2f} - ${price_stats['max_price']:.2f}")


def create_spark_session() -> SparkSession:
    """Create and configure Spark session."""
    return SparkSession.builder \
        .appName("ECommerceDataPreprocessing") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()


if __name__ == "__main__":
    # Example usage
    spark = create_spark_session()
    cleaner = DataCleaner(spark)
    
    # Clean data
    cleaner.clean_user_interactions(
        "data/raw/user_interactions.csv",
        "data/processed/user_interactions.parquet"
    )
    
    cleaner.clean_product_data(
        "data/raw/products.csv",
        "data/processed/products.parquet"
    )
    
    spark.stop()
