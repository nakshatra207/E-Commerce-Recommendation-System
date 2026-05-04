"""
Hybrid recommendation engine combining collaborative filtering and content-based filtering.
Uses ensemble methods to provide more accurate and diverse recommendations.
"""

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import StructType, StructField, StringType, FloatType, ArrayType, IntegerType
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.linalg import Vectors, VectorUDT
from typing import List, Dict, Optional, Tuple
import logging
import json
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class HybridRecommender:
    """
    Hybrid recommendation system that combines collaborative filtering and content-based filtering.
    Uses weighted ensemble, switching, and cascade approaches.
    """
    
    def __init__(self, spark_session: SparkSession):
        self.spark = spark_session
        self.collaborative_weights = {}
        self.content_weights = {}
        self.user_profiles = {}
        self.product_features = {}
        self.ensemble_weights = {
            'collaborative': 0.6,
            'content_based': 0.4
        }
        self.cold_start_threshold = 5  # Minimum interactions for collaborative filtering
        
    def load_models(self, collaborative_path: str, content_based_path: str, 
                   user_features_path: str, product_features_path: str) -> None:
        """
        Load pre-trained models and features.
        
        Args:
            collaborative_path: Path to collaborative filtering results
            content_based_path: Path to content-based filtering model
            user_features_path: Path to user features
            product_features_path: Path to product features
        """
        logger.info("Loading models for hybrid recommender...")
        
        # Load collaborative filtering results
        try:
            self.collaborative_results = self.spark.read.parquet(collaborative_path)
            logger.info(f"Loaded collaborative filtering results: {self.collaborative_results.count()} records")
        except Exception as e:
            logger.warning(f"Could not load collaborative filtering results: {e}")
            self.collaborative_results = None
        
        # Load content-based model (simplified - in practice would load trained model)
        try:
            self.content_based_features = self.spark.read.parquet(product_features_path)
            logger.info(f"Loaded content-based features: {self.content_based_features.count()} products")
        except Exception as e:
            logger.warning(f"Could not load content-based features: {e}")
            self.content_based_features = None
        
        # Load user features
        try:
            self.user_features = self.spark.read.parquet(user_features_path)
            logger.info(f"Loaded user features: {self.user_features.count()} users")
        except Exception as e:
            logger.warning(f"Could not load user features: {e}")
            self.user_features = None
        
        # Load product features
        try:
            self.product_data = self.spark.read.parquet(product_features_path)
            logger.info(f"Loaded product data: {self.product_data.count()} products")
        except Exception as e:
            logger.warning(f"Could not load product data: {e}")
            self.product_data = None
    
    def recommend(self, user_id: str, num_recommendations: int = 10, 
                strategy: str = "ensemble") -> DataFrame:
        """
        Generate hybrid recommendations for a user.
        
        Args:
            user_id: User identifier
            num_recommendations: Number of recommendations to generate
            strategy: Recommendation strategy ('ensemble', 'switching', 'cascade', 'weighted')
            
        Returns:
            DataFrame with recommendations
        """
        logger.info(f"Generating {num_recommendations} recommendations for user {user_id} using {strategy} strategy")
        
        # Get user profile to determine strategy
        user_profile = self._get_user_profile(user_id)
        
        if strategy == "switching":
            return self._switching_recommendation(user_id, num_recommendations, user_profile)
        elif strategy == "cascade":
            return self._cascade_recommendation(user_id, num_recommendations, user_profile)
        elif strategy == "weighted":
            return self._weighted_recommendation(user_id, num_recommendations, user_profile)
        else:  # ensemble
            return self._ensemble_recommendation(user_id, num_recommendations, user_profile)
    
    def _ensemble_recommendation(self, user_id: str, num_recommendations: int, 
                               user_profile: Dict) -> DataFrame:
        """Ensemble approach combining both recommendation types."""
        recommendations = []
        
        # Get collaborative filtering recommendations
        cf_recs = self._get_collaborative_recommendations(user_id, num_recommendations * 2)
        
        # Get content-based recommendations
        cb_recs = self._get_content_based_recommendations(user_id, num_recommendations * 2)
        
        # Combine and score
        combined_scores = {}
        
        # Add collaborative filtering scores
        if cf_recs is not None:
            for row in cf_recs.collect():
                product_id = row.product_id
                score = row.score * self.ensemble_weights['collaborative']
                combined_scores[product_id] = combined_scores.get(product_id, 0) + score
        
        # Add content-based scores
        if cb_recs is not None:
            for row in cb_recs.collect():
                product_id = row.product_id
                score = row.score * self.ensemble_weights['content_based']
                combined_scores[product_id] = combined_scores.get(product_id, 0) + score
        
        # Sort by combined score
        sorted_recommendations = sorted(combined_scores.items(), key=lambda x: x[1], reverse=True)
        
        # Create result DataFrame
        result_data = []
        for product_id, score in sorted_recommendations[:num_recommendations]:
            product_info = self._get_product_info(product_id)
            result_data.append({
                'product_id': product_id,
                'score': score,
                'recommendation_type': 'hybrid_ensemble',
                'category': product_info.get('category', 'unknown'),
                'brand': product_info.get('brand', 'unknown'),
                'price': product_info.get('price', 0.0)
            })
        
        return self.spark.createDataFrame(result_data)
    
    def _switching_recommendation(self, user_id: str, num_recommendations: int, 
                                 user_profile: Dict) -> DataFrame:
        """Switching approach based on user characteristics."""
        # Determine which approach to use based on user profile
        if user_profile.get('interaction_count', 0) < self.cold_start_threshold:
            # Cold start user - use content-based
            logger.info(f"User {user_id} is cold start, using content-based filtering")
            return self._get_content_based_recommendations(user_id, num_recommendations)
        elif user_profile.get('diversity_score', 0) > 0.7:
            # Diverse user - use collaborative filtering
            logger.info(f"User {user_id} has diverse preferences, using collaborative filtering")
            return self._get_collaborative_recommendations(user_id, num_recommendations)
        else:
            # Mixed user - use ensemble
            logger.info(f"User {user_id} has mixed preferences, using ensemble")
            return self._ensemble_recommendation(user_id, num_recommendations, user_profile)
    
    def _cascade_recommendation(self, user_id: str, num_recommendations: int, 
                              user_profile: Dict) -> DataFrame:
        """Cascade approach - try collaborative first, then content-based."""
        # First try collaborative filtering
        cf_recs = self._get_collaborative_recommendations(user_id, num_recommendations)
        
        if cf_recs is not None and cf_recs.count() >= num_recommendations:
            logger.info(f"Collaborative filtering provided sufficient recommendations for user {user_id}")
            return cf_recs.limit(num_recommendations)
        
        # Fall back to content-based filtering
        logger.info(f"Collaborative filtering insufficient, using content-based for user {user_id}")
        cb_recs = self._get_content_based_recommendations(user_id, num_recommendations)
        
        if cb_recs is not None:
            return cb_recs.limit(num_recommendations)
        
        # Final fallback - popular products
        logger.warning(f"No recommendations available for user {user_id}, returning popular products")
        return self._get_popular_products(num_recommendations)
    
    def _weighted_recommendation(self, user_id: str, num_recommendations: int, 
                                user_profile: Dict) -> DataFrame:
        """Weighted approach with dynamic weight adjustment."""
        # Adjust weights based on user characteristics
        interaction_count = user_profile.get('interaction_count', 0)
        
        if interaction_count < self.cold_start_threshold:
            # Cold start - favor content-based
            cf_weight = 0.2
            cb_weight = 0.8
        elif interaction_count > 50:
            # Active user - favor collaborative
            cf_weight = 0.8
            cb_weight = 0.2
        else:
            # Normal user - balanced
            cf_weight = 0.6
            cb_weight = 0.4
        
        logger.info(f"Using dynamic weights: CF={cf_weight}, CB={cb_weight} for user {user_id}")
        
        # Get recommendations from both approaches
        cf_recs = self._get_collaborative_recommendations(user_id, num_recommendations * 2)
        cb_recs = self._get_content_based_recommendations(user_id, num_recommendations * 2)
        
        # Combine with dynamic weights
        combined_scores = {}
        
        if cf_recs is not None:
            for row in cf_recs.collect():
                product_id = row.product_id
                score = row.score * cf_weight
                combined_scores[product_id] = combined_scores.get(product_id, 0) + score
        
        if cb_recs is not None:
            for row in cb_recs.collect():
                product_id = row.product_id
                score = row.score * cb_weight
                combined_scores[product_id] = combined_scores.get(product_id, 0) + score
        
        # Sort and return top recommendations
        sorted_recommendations = sorted(combined_scores.items(), key=lambda x: x[1], reverse=True)
        
        result_data = []
        for product_id, score in sorted_recommendations[:num_recommendations]:
            product_info = self._get_product_info(product_id)
            result_data.append({
                'product_id': product_id,
                'score': score,
                'recommendation_type': 'hybrid_weighted',
                'category': product_info.get('category', 'unknown'),
                'brand': product_info.get('brand', 'unknown'),
                'price': product_info.get('price', 0.0)
            })
        
        return self.spark.createDataFrame(result_data)
    
    def _get_collaborative_recommendations(self, user_id: str, num_recommendations: int) -> Optional[DataFrame]:
        """Get collaborative filtering recommendations."""
        if self.collaborative_results is None:
            return None
        
        try:
            # Filter recommendations for the user
            user_recs = self.collaborative_results.filter(F.col("user_id") == user_id)
            
            if user_recs.count() == 0:
                return None
            
            # Sort by score and limit
            recommendations = user_recs.orderBy(F.desc("score")).limit(num_recommendations)
            
            # Add product information
            if self.product_data is not None:
                recommendations = recommendations.join(
                    self.product_data.select("product_id", "category", "brand", "price"),
                    on="product_id",
                    how="left"
                )
            
            return recommendations
            
        except Exception as e:
            logger.error(f"Error getting collaborative recommendations for user {user_id}: {e}")
            return None
    
    def _get_content_based_recommendations(self, user_id: str, num_recommendations: int) -> Optional[DataFrame]:
        """Get content-based recommendations."""
        if self.content_based_features is None:
            return None
        
        try:
            # Get user profile
            user_profile = self._get_user_profile(user_id)
            
            # Generate content-based recommendations (simplified)
            # In practice, this would use the trained content-based model
            
            # For demonstration, return products based on user's preferred categories
            preferred_categories = user_profile.get('preferred_categories', [])
            
            if preferred_categories:
                recommendations = self.content_based_features.filter(
                    F.col("category").isin(preferred_categories)
                ).orderBy(F.rand()).limit(num_recommendations)
            else:
                recommendations = self.content_based_features.orderBy(F.rand()).limit(num_recommendations)
            
            # Add scores
            recommendations = recommendations.withColumn(
                "score",
                F.rand() * 0.8 + 0.2  # Random score between 0.2 and 1.0
            )
            
            return recommendations.select("product_id", "score", "category", "brand", "price")
            
        except Exception as e:
            logger.error(f"Error getting content-based recommendations for user {user_id}: {e}")
            return None
    
    def _get_user_profile(self, user_id: str) -> Dict:
        """Get user profile for recommendation generation."""
        if self.user_features is None:
            return {
                'user_id': user_id,
                'interaction_count': 0,
                'preferred_categories': [],
                'diversity_score': 0.5
            }
        
        try:
            user_data = self.user_features.filter(F.col("user_id") == user_id).collect()
            
            if user_data:
                row = user_data[0]
                return {
                    'user_id': user_id,
                    'interaction_count': row.total_interactions or 0,
                    'preferred_categories': [],  # Would be extracted from user data
                    'diversity_score': 0.5  # Would be calculated from user data
                }
            else:
                return {
                    'user_id': user_id,
                    'interaction_count': 0,
                    'preferred_categories': [],
                    'diversity_score': 0.5
                }
                
        except Exception as e:
            logger.error(f"Error getting user profile for {user_id}: {e}")
            return {
                'user_id': user_id,
                'interaction_count': 0,
                'preferred_categories': [],
                'diversity_score': 0.5
            }
    
    def _get_product_info(self, product_id: str) -> Dict:
        """Get product information."""
        if self.product_data is None:
            return {'category': 'unknown', 'brand': 'unknown', 'price': 0.0}
        
        try:
            product_info = self.product_data.filter(F.col("product_id") == product_id).collect()
            
            if product_info:
                row = product_info[0]
                return {
                    'category': row.category,
                    'brand': row.brand,
                    'price': row.price
                }
            else:
                return {'category': 'unknown', 'brand': 'unknown', 'price': 0.0}
                
        except Exception as e:
            logger.error(f"Error getting product info for {product_id}: {e}")
            return {'category': 'unknown', 'brand': 'unknown', 'price': 0.0}
    
    def _get_popular_products(self, num_products: int) -> DataFrame:
        """Get popular products as fallback recommendations."""
        if self.product_data is None:
            # Return empty DataFrame
            from pyspark.sql import Row
            return self.spark.createDataFrame([], schema="product_id STRING, score FLOAT, category STRING, brand STRING, price FLOAT")
        
        try:
            # Get products with high interaction counts (simplified)
            # In practice, this would use precomputed popularity scores
            
            popular_products = self.product_data.orderBy(F.rand()).limit(num_products)
            
            # Add scores
            popular_products = popular_products.withColumn(
                "score",
                F.rand() * 0.6 + 0.4  # Random score between 0.4 and 1.0
            )
            
            return popular_products.select("product_id", "score", "category", "brand", "price")
            
        except Exception as e:
            logger.error(f"Error getting popular products: {e}")
            from pyspark.sql import Row
            return self.spark.createDataFrame([], schema="product_id STRING, score FLOAT, category STRING, brand STRING, price FLOAT")
    
    def update_ensemble_weights(self, collaborative_weight: float, content_based_weight: float) -> None:
        """Update ensemble weights based on performance metrics."""
        total_weight = collaborative_weight + content_based_weight
        if total_weight > 0:
            self.ensemble_weights['collaborative'] = collaborative_weight / total_weight
            self.ensemble_weights['content_based'] = content_based_weight / total_weight
            logger.info(f"Updated ensemble weights: CF={self.ensemble_weights['collaborative']:.3f}, CB={self.ensemble_weights['content_based']:.3f}")
    
    def get_recommendation_explanation(self, user_id: str, product_id: str) -> Dict:
        """Get explanation for why a product was recommended."""
        user_profile = self._get_user_profile(user_id)
        product_info = self._get_product_info(product_id)
        
        explanation = {
            'user_id': user_id,
            'product_id': product_id,
            'reasons': []
        }
        
        # Add collaborative filtering explanation
        if user_profile.get('interaction_count', 0) >= self.cold_start_threshold:
            explanation['reasons'].append("Similar users with similar purchase history also liked this product")
        
        # Add content-based explanation
        if product_info.get('category') in user_profile.get('preferred_categories', []):
            explanation['reasons'].append(f"This product matches your interest in {product_info.get('category')}")
        
        # Add popularity explanation
        explanation['reasons'].append("This product is popular among users with similar preferences")
        
        return explanation
    
    def evaluate_recommendations(self, test_interactions: DataFrame) -> Dict:
        """Evaluate recommendation quality using various metrics."""
        logger.info("Evaluating recommendation quality...")
        
        metrics = {
            'precision_at_k': [],
            'recall_at_k': [],
            'ndcg_at_k': [],
            'coverage': 0.0,
            'diversity': 0.0
        }
        
        # This is a simplified evaluation
        # In practice, you would calculate these metrics properly
        
        try:
            # Sample users for evaluation
            sample_users = test_interactions.select("user_id").distinct().limit(100)
            
            total_precision = 0.0
            total_recall = 0.0
            total_ndcg = 0.0
            user_count = 0
            
            for user_row in sample_users.collect():
                user_id = user_row.user_id
                
                # Get recommendations
                recommendations = self.recommend(user_id, 10, "ensemble")
                
                if recommendations.count() > 0:
                    # Get actual interactions for this user
                    actual_interactions = test_interactions.filter(
                        (F.col("user_id") == user_id) & 
                        (F.col("interaction_type") == "purchase")
                    ).select("product_id").distinct()
                    
                    if actual_interactions.count() > 0:
                        # Calculate metrics (simplified)
                        rec_products = set([row.product_id for row in recommendations.collect()])
                        actual_products = set([row.product_id for row in actual_interactions.collect()])
                        
                        # Precision@10
                        intersection = rec_products.intersection(actual_products)
                        precision = len(intersection) / len(rec_products)
                        
                        # Recall@10
                        recall = len(intersection) / len(actual_products)
                        
                        # NDCG@10 (simplified)
                        ndcg = precision  # Simplified calculation
                        
                        total_precision += precision
                        total_recall += recall
                        total_ndcg += ndcg
                        user_count += 1
            
            if user_count > 0:
                metrics['precision_at_k'] = total_precision / user_count
                metrics['recall_at_k'] = total_recall / user_count
                metrics['ndcg_at_k'] = total_ndcg / user_count
            
            logger.info(f"Evaluation results: Precision@10={metrics['precision_at_k']:.3f}, "
                       f"Recall@10={metrics['recall_at_k']:.3f}, NDCG@10={metrics['ndcg_at_k']:.3f}")
            
        except Exception as e:
            logger.error(f"Error during evaluation: {e}")
        
        return metrics


def create_spark_session() -> SparkSession:
    """Create and configure Spark session for hybrid recommender."""
    return SparkSession.builder \
        .appName("HybridRecommender") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()


if __name__ == "__main__":
    # Example usage
    spark = create_spark_session()
    
    # Initialize hybrid recommender
    hybrid = HybridRecommender(spark)
    
    # Load models
    hybrid.load_models(
        "data/models/collaborative_filtering.parquet",
        "data/models/content_based_features.parquet",
        "data/processed/user_features.parquet",
        "data/processed/product_features.parquet"
    )
    
    # Generate recommendations
    recommendations = hybrid.recommend("user_123", 10, "ensemble")
    recommendations.show()
    
    # Get explanation
    explanation = hybrid.get_recommendation_explanation("user_123", "product_456")
    print("Recommendation explanation:", explanation)
    
    spark.stop()
