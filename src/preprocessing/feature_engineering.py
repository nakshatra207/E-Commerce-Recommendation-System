"""
Feature engineering module for e-commerce recommendation system.
Creates advanced features for recommendation algorithms.
"""

import pandas as pd
import numpy as np
from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, ArrayType
from pyspark.ml.feature import VectorAssembler, StandardScaler, MinMaxScaler
from pyspark.ml.linalg import Vectors, VectorUDT
from typing import Dict, List, Optional
import logging
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class FeatureEngineer:
    """Class for creating advanced features for recommendation systems."""
    
    def __init__(self, spark_session: SparkSession):
        self.spark = spark_session
    
    def create_user_features(self, interactions_path: str, output_path: str) -> None:
        """
        Create user-level features from interaction data.
        
        Args:
            interactions_path: Path to cleaned interaction data
            output_path: Path to save user features
        """
        logger.info("Creating user features...")
        
        # Load interaction data
        interactions = self.spark.read.parquet(interactions_path)
        
        # 1. Basic user statistics
        user_stats = self._create_user_statistics(interactions)
        
        # 2. Temporal features
        temporal_features = self._create_temporal_features(interactions)
        
        # 3. Category preferences
        category_features = self._create_category_preferences(interactions)
        
        # 4. Behavioral patterns
        behavioral_features = self._create_behavioral_patterns(interactions)
        
        # 5. Price sensitivity
        price_features = self._create_price_sensitivity_features(interactions)
        
        # 6. Device preferences
        device_features = self._create_device_preferences(interactions)
        
        # Join all features
        user_features = user_stats.join(temporal_features, on="user_id", how="left")
        user_features = user_features.join(category_features, on="user_id", how="left")
        user_features = user_features.join(behavioral_features, on="user_id", how="left")
        user_features = user_features.join(price_features, on="user_id", how="left")
        user_features = user_features.join(device_features, on="user_id", how="left")
        
        # Fill missing values
        user_features = user_features.fillna(0)
        
        # Save features
        logger.info(f"Saving user features to {output_path}")
        user_features.write.parquet(output_path, mode="overwrite")
        
        # Print statistics
        self._print_user_feature_stats(user_features)
    
    def create_product_features(self, products_path: str, interactions_path: str, output_path: str) -> None:
        """
        Create product-level features combining product data and interaction data.
        
        Args:
            products_path: Path to cleaned product data
            interactions_path: Path to cleaned interaction data
            output_path: Path to save product features
        """
        logger.info("Creating product features...")
        
        # Load data
        products = self.spark.read.parquet(products_path)
        interactions = self.spark.read.parquet(interactions_path)
        
        # 1. Product popularity features
        popularity_features = self._create_product_popularity_features(interactions)
        
        # 2. Product interaction patterns
        interaction_patterns = self._create_product_interaction_patterns(interactions)
        
        # 3. Time-based popularity trends
        temporal_popularity = self._create_temporal_popularity_features(interactions)
        
        # 4. User affinity features
        user_affinity = self._create_user_affinity_features(interactions)
        
        # 5. Content features
        content_features = self._create_content_features(products)
        
        # Join all features
        product_features = products.join(popularity_features, on="product_id", how="left")
        product_features = product_features.join(interaction_patterns, on="product_id", how="left")
        product_features = product_features.join(temporal_popularity, on="product_id", how="left")
        product_features = product_features.join(user_affinity, on="product_id", how="left")
        product_features = product_features.join(content_features, on="product_id", how="left")
        
        # Fill missing values
        product_features = product_features.fillna(0)
        
        # Save features
        logger.info(f"Saving product features to {output_path}")
        product_features.write.parquet(output_path, mode="overwrite")
        
        # Print statistics
        self._print_product_feature_stats(product_features)
    
    def create_interaction_matrix(self, interactions_path: str, output_path: str, 
                                interaction_type: str = "purchase") -> None:
        """
        Create user-item interaction matrix for collaborative filtering.
        
        Args:
            interactions_path: Path to cleaned interaction data
            output_path: Path to save interaction matrix
            interaction_type: Type of interaction to use for matrix
        """
        logger.info(f"Creating interaction matrix for {interaction_type}...")
        
        # Load interaction data
        interactions = self.spark.read.parquet(interactions_path)
        
        # Filter by interaction type
        if interaction_type != "all":
            interactions = interactions.filter(F.col("interaction_type") == interaction_type)
        
        # Create user-item matrix with ratings
        interaction_matrix = interactions.groupBy("user_id", "product_id").agg(
            F.sum("interaction_weight").alias("rating"),
            F.count("*").alias("interaction_count"),
            F.avg("normalized_rating").alias("avg_rating"),
            F.max("timestamp").alias("last_interaction")
        )
        
        # Normalize ratings
        rating_stats = interaction_matrix.select(
            F.mean("rating").alias("mean_rating"),
            F.stddev("rating").alias("std_rating")
        ).collect()[0]
        
        interaction_matrix = interaction_matrix.withColumn(
            "normalized_rating_matrix",
            (F.col("rating") - rating_stats["mean_rating"]) / F.lit(rating_stats["std_rating"] or 1.0)
        )
        
        # Save matrix
        logger.info(f"Saving interaction matrix to {output_path}")
        interaction_matrix.write.parquet(output_path, mode="overwrite")
        
        logger.info(f"Created matrix with {interaction_matrix.count()} interactions")
    
    def _create_user_statistics(self, interactions: DataFrame) -> DataFrame:
        """Create basic user statistics."""
        return interactions.groupBy("user_id").agg(
            F.count("*").alias("total_interactions"),
            F.countDistinct("product_id").alias("unique_products"),
            F.countDistinct("session_id").alias("unique_sessions"),
            F.avg("interaction_weight").alias("avg_interaction_weight"),
            F.sum("interaction_weight").alias("total_weight"),
            F.min("timestamp").alias("first_interaction"),
            F.max("timestamp").alias("last_interaction"),
            F.countDistinct("interaction_type").alias("unique_interaction_types")
        ).withColumn(
            "days_active",
            F.datediff(F.col("last_interaction"), F.col("first_interaction"))
        )
    
    def _create_temporal_features(self, interactions: DataFrame) -> DataFrame:
        """Create temporal behavior features."""
        # Hour preferences
        hour_prefs = interactions.groupBy("user_id").pivot("hour").count()
        
        # Day of week preferences
        dow_prefs = interactions.groupBy("user_id").pivot("day_of_week").count()
        
        # Weekend vs weekday ratio
        temporal_split = interactions.groupBy("user_id").agg(
            F.sum(F.when(F.col("is_weekend") == 1, 1).otherwise(0)).alias("weekend_interactions"),
            F.sum(F.when(F.col("is_weekend") == 0, 1).otherwise(0)).alias("weekday_interactions")
        ).withColumn(
            "weekend_ratio",
            F.col("weekend_interactions") / (F.col("weekend_interactions") + F.col("weekday_interactions"))
        )
        
        return temporal_split
    
    def _create_category_preferences(self, interactions: DataFrame) -> DataFrame:
        """Create category preference features."""
        # Join with product data to get categories
        products = self.spark.read.parquet("data/processed/products.parquet")
        
        interactions_with_category = interactions.join(
            products.select("product_id", "category"), 
            on="product_id", 
            how="left"
        )
        
        # Category preferences
        category_counts = interactions_with_category.groupBy("user_id", "category").count()
        total_interactions = interactions_with_category.groupBy("user_id").count()
        
        category_prefs = category_counts.join(
            total_interactions.withColumnRenamed("count", "total_count"),
            on="user_id"
        ).withColumn(
            "category_preference_ratio",
            F.col("count") / F.col("total_count")
        ).drop("total_count")
        
        # Pivot to create features
        top_categories = category_counts.groupBy("category").count().orderBy(F.desc("count")).limit(10)
        top_category_list = [row.category for row in top_categories.collect()]
        
        category_features = category_prefs.filter(F.col("category").isin(top_category_list)) \
            .groupBy("user_id").pivot("category").sum("category_preference_ratio")
        
        return category_features
    
    def _create_behavioral_patterns(self, interactions: DataFrame) -> DataFrame:
        """Create behavioral pattern features."""
        return interactions.groupBy("user_id").agg(
            F.sum(F.when(F.col("interaction_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.sum(F.when(F.col("interaction_type") == "cart", 1).otherwise(0)).alias("cart_count"),
            F.sum(F.when(F.col("interaction_type") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("interaction_type") == "wishlist", 1).otherwise(0)).alias("wishlist_count"),
            F.avg(F.when(F.col("interaction_type") == "purchase", F.col("price")).otherwise(None)).alias("avg_purchase_price"),
            F.expr("percentile_approx(price, 0.5)").alias("median_price"),
            F.sum(F.when(F.col("rating") >= 4, 1).otherwise(0)).alias("high_rating_count"),
            F.sum(F.when(F.col("rating") <= 2, 1).otherwise(0)).alias("low_rating_count")
        ).withColumn(
            "purchase_rate",
            F.col("purchase_count") / F.col("total_interactions")
        ).withColumn(
            "cart_to_purchase_rate",
            F.when(F.col("cart_count") > 0, F.col("purchase_count") / F.col("cart_count")).otherwise(0)
        )
    
    def _create_price_sensitivity_features(self, interactions: DataFrame) -> DataFrame:
        """Create price sensitivity features."""
        return interactions.groupBy("user_id").agg(
            F.avg("price").alias("avg_price_seen"),
            F.expr("percentile_approx(price, 0.25)").alias("price_25th"),
            F.expr("percentile_approx(price, 0.75)").alias("price_75th"),
            F.stddev("price").alias("price_std"),
            F.min("price").alias("min_price_seen"),
            F.max("price").alias("max_price_seen")
        ).withColumn(
            "price_range",
            F.col("max_price_seen") - F.col("min_price_seen")
        ).withColumn(
            "price_sensitivity",
            F.col("price_std") / F.col("avg_price_seen")
        )
    
    def _create_device_preferences(self, interactions: DataFrame) -> DataFrame:
        """Create device preference features."""
        device_counts = interactions.groupBy("user_id", "device_type").count()
        total_interactions = interactions.groupBy("user_id").count()
        
        device_prefs = device_counts.join(
            total_interactions.withColumnRenamed("count", "total_count"),
            on="user_id"
        ).withColumn(
            "device_preference_ratio",
            F.col("count") / F.col("total_count")
        ).drop("total_count")
        
        # Pivot to create features
        device_features = device_prefs.groupBy("user_id").pivot("device_type").sum("device_preference_ratio")
        
        return device_features
    
    def _create_product_popularity_features(self, interactions: DataFrame) -> DataFrame:
        """Create product popularity features."""
        return interactions.groupBy("product_id").agg(
            F.count("*").alias("total_interactions"),
            F.countDistinct("user_id").alias("unique_users"),
            F.avg("interaction_weight").alias("avg_weight"),
            F.sum("interaction_weight").alias("total_weight"),
            F.countDistinct("session_id").alias("unique_sessions"),
            F.sum(F.when(F.col("interaction_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.sum(F.when(F.col("rating") >= 4, 1).otherwise(0)).alias("high_rating_count")
        ).withColumn(
            "purchase_rate",
            F.col("purchase_count") / F.col("total_interactions")
        ).withColumn(
            "user_per_interaction_ratio",
            F.col("unique_users") / F.col("total_interactions")
        )
    
    def _create_product_interaction_patterns(self, interactions: DataFrame) -> DataFrame:
        """Create product interaction pattern features."""
        return interactions.groupBy("product_id").agg(
            F.sum(F.when(F.col("interaction_type") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("interaction_type") == "click", 1).otherwise(0)).alias("click_count"),
            F.sum(F.when(F.col("interaction_type") == "cart", 1).otherwise(0)).alias("cart_count"),
            F.sum(F.when(F.col("interaction_type") == "wishlist", 1).otherwise(0)).alias("wishlist_count"),
            F.avg("rating").alias("avg_rating"),
            F.expr("percentile_approx(rating, 0.5)").alias("median_rating"),
            F.stddev("rating").alias("rating_std")
        ).withColumn(
            "click_to_view_rate",
            F.when(F.col("view_count") > 0, F.col("click_count") / F.col("view_count")).otherwise(0)
        ).withColumn(
            "cart_to_view_rate",
            F.when(F.col("view_count") > 0, F.col("cart_count") / F.col("view_count")).otherwise(0)
        )
    
    def _create_temporal_popularity_features(self, interactions: DataFrame) -> DataFrame:
        """Create temporal popularity trend features."""
        # Recent popularity (last 30 days)
        current_time = datetime.now()
        thirty_days_ago = current_time - timedelta(days=30)
        
        recent_interactions = interactions.filter(F.col("timestamp") >= F.lit(thirty_days_ago))
        older_interactions = interactions.filter(F.col("timestamp") < F.lit(thirty_days_ago))
        
        recent_stats = recent_interactions.groupBy("product_id").agg(
            F.count("*").alias("recent_interactions"),
            F.countDistinct("user_id").alias("recent_users")
        )
        
        older_stats = older_interactions.groupBy("product_id").agg(
            F.count("*").alias("older_interactions"),
            F.countDistinct("user_id").alias("older_users")
        )
        
        temporal_trends = recent_stats.join(older_stats, on="product_id", how="left").fillna(0)
        
        temporal_trends = temporal_trends.withColumn(
            "popularity_trend",
            F.when(F.col("older_interactions") > 0, 
                   F.col("recent_interactions") / F.col("older_interactions")).otherwise(1.0)
        ).withColumn(
            "user_growth_trend",
            F.when(F.col("older_users") > 0,
                   F.col("recent_users") / F.col("older_users")).otherwise(1.0)
        )
        
        return temporal_trends
    
    def _create_user_affinity_features(self, interactions: DataFrame) -> DataFrame:
        """Create user affinity features for products."""
        return interactions.groupBy("product_id").agg(
            F.countDistinct("user_id").alias("total_unique_users"),
            F.avg("interaction_weight").alias("avg_user_affinity"),
            F.expr("percentile_approx(interaction_weight, 0.5)").alias("median_affinity"),
            F.stddev("interaction_weight").alias("affinity_std"),
            F.sum(F.when(F.col("device_type") == "mobile", 1).otherwise(0)).alias("mobile_users"),
            F.sum(F.when(F.col("device_type") == "desktop", 1).otherwise(0)).alias("desktop_users")
        ).withColumn(
            "mobile_ratio",
            F.col("mobile_users") / F.col("total_unique_users")
        )
    
    def _create_content_features(self, products: DataFrame) -> DataFrame:
        """Create content-based features from product data."""
        return products.select("product_id", "category", "subcategory", "brand", 
                             "price", "price_category", "description_length", "features_length")
    
    def _print_user_feature_stats(self, features: DataFrame) -> None:
        """Print statistics about user features."""
        logger.info("=== User Feature Statistics ===")
        logger.info(f"Total users: {features.count():,}")
        
        # Sample some key statistics
        key_features = ["total_interactions", "unique_products", "days_active", "purchase_rate"]
        for feature in key_features:
            if feature in features.columns:
                stats = features.select(
                    F.mean(feature).alias("mean"),
                    F.expr("percentile_approx(" + feature + ", 0.5)").alias("median"),
                    F.min(feature).alias("min"),
                    F.max(feature).alias("max")
                ).collect()[0]
                
                logger.info(f"{feature}: mean={stats['mean']:.2f}, median={stats['median']:.2f}, "
                           f"range=[{stats['min']:.2f}, {stats['max']:.2f}]")
    
    def _print_product_feature_stats(self, features: DataFrame) -> None:
        """Print statistics about product features."""
        logger.info("=== Product Feature Statistics ===")
        logger.info(f"Total products: {features.count():,}")
        
        # Sample some key statistics
        key_features = ["total_interactions", "unique_users", "purchase_rate", "avg_rating"]
        for feature in key_features:
            if feature in features.columns:
                stats = features.select(
                    F.mean(feature).alias("mean"),
                    F.expr("percentile_approx(" + feature + ", 0.5)").alias("median"),
                    F.min(feature).alias("min"),
                    F.max(feature).alias("max")
                ).collect()[0]
                
                logger.info(f"{feature}: mean={stats['mean']:.2f}, median={stats['median']:.2f}, "
                           f"range=[{stats['min']:.2f}, {stats['max']:.2f}]")


if __name__ == "__main__":
    # Example usage
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder \
        .appName("FeatureEngineering") \
        .getOrCreate()
    
    engineer = FeatureEngineer(spark)
    
    # Create features
    engineer.create_user_features(
        "data/processed/user_interactions.parquet",
        "data/processed/user_features.parquet"
    )
    
    engineer.create_product_features(
        "data/processed/products.parquet",
        "data/processed/user_interactions.parquet",
        "data/processed/product_features.parquet"
    )
    
    engineer.create_interaction_matrix(
        "data/processed/user_interactions.parquet",
        "data/processed/interaction_matrix.parquet"
    )
    
    spark.stop()
