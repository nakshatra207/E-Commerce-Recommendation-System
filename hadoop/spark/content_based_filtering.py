"""
Content-based filtering implementation using Apache Spark.
Recommends products based on item features and user preferences.
"""

from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import StructType, StructField, StringType, FloatType, ArrayType, IntegerType
from pyspark.ml.feature import Tokenizer, StopWordsRemover, CountVectorizer, IDF, StringIndexer, VectorAssembler
from pyspark.ml.linalg import VectorUDT, Vectors
from pyspark.ml import Pipeline
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator
from typing import List, Dict, Optional
import logging
import numpy as np

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ContentBasedFiltering:
    """Content-based recommendation system using Spark MLlib."""
    
    def __init__(self, spark_session: SparkSession):
        self.spark = spark_session
        self.user_profile_model = None
        self.feature_pipeline = None
        self.similarity_matrix = None
        self.user_profiles_df = None
        self.product_features_df = None
    
    def train(self, interactions_path: str, products_path: str, user_features_path: str) -> None:
        """
        Train the content-based filtering model.
        
        Args:
            interactions_path: Path to user interaction data
            products_path: Path to product data
            user_features_path: Path to user features
        """
        logger.info("Training content-based filtering model...")
        
        # Load data
        interactions = self.spark.read.parquet(interactions_path)
        products = self.spark.read.parquet(products_path)
        user_features = self.spark.read.parquet(user_features_path)
        
        # 1. Create product content features
        product_features = self._create_product_content_features(products)
        self.product_features_df = product_features
        
        # 2. Create user preference profiles
        user_profiles = self._create_user_profiles(interactions, product_features, user_features)
        self.user_profiles_df = user_profiles
        
        # 3. Build similarity matrix
        self._build_similarity_matrix(product_features)
        
        # 4. Train user preference model
        self._train_user_preference_model(user_profiles, product_features)
        
        logger.info("Content-based filtering model training completed")
    
    def recommend_products(self, user_id: str, num_recommendations: int = 10) -> DataFrame:
        """
        Generate recommendations for a specific user.
        
        Args:
            user_id: User identifier
            num_recommendations: Number of recommendations to generate
            
        Returns:
            DataFrame with product recommendations
        """
        if self.user_profile_model is None:
            raise ValueError("Model not trained. Call train() first.")
        
        logger.info(f"Generating {num_recommendations} recommendations for user {user_id}")
        
        # Get user profile
        user_profile = self._get_user_profile(user_id)
        
        if user_profile is None:
            logger.warning(f"No profile found for user {user_id}")
            return self._get_popular_products(num_recommendations)
        
        # Calculate content-based scores
        recommendations = self._calculate_content_scores(user_profile, num_recommendations)
        
        return recommendations
    
    def _create_product_content_features(self, products: DataFrame) -> DataFrame:
        """Create content features for products."""
        logger.info("Creating product content features...")
        
        # 1. Text processing for description and features
        # Combine text fields
        products = products.withColumn(
            "combined_text",
            F.concat_ws(" ", 
                       F.coalesce(F.col("description"), F.lit("")),
                       F.coalesce(F.col("features"), F.lit("")),
                       F.col("category"),
                       F.coalesce(F.col("subcategory"), F.lit("")),
                       F.col("brand"))
        )
        
        # 2. Text feature extraction
        tokenizer = Tokenizer(inputCol="combined_text", outputCol="tokens")
        remover = StopWordsRemover(inputCol="tokens", outputCol="filtered_tokens")
        vectorizer = CountVectorizer(inputCol="filtered_tokens", outputCol="raw_features", vocabSize=10000)
        idf = IDF(inputCol="raw_features", outputCol="text_features")
        
        # 3. Categorical feature encoding
        category_indexer = StringIndexer(inputCol="category", outputCol="category_index")
        brand_indexer = StringIndexer(inputCol="brand", outputCol="brand_index")
        price_category_indexer = StringIndexer(inputCol="price_category", outputCol="price_category_index")
        
        # 4. Numerical feature scaling
        assembler = VectorAssembler(
            inputCols=["price", "description_length", "features_length"],
            outputCol="numerical_features"
        )
        
        # 5. Build pipeline
        self.feature_pipeline = Pipeline(stages=[
            tokenizer, remover, vectorizer, idf,
            category_indexer, brand_indexer, price_category_indexer,
            assembler
        ])
        
        # 6. Fit and transform
        pipeline_model = self.feature_pipeline.fit(products)
        product_features = pipeline_model.transform(products)
        
        # 7. Create final feature vector
        final_assembler = VectorAssembler(
            inputCols=["text_features", "category_index", "brand_index", 
                       "price_category_index", "numerical_features"],
            outputCol="content_features"
        )
        
        product_features = final_assembler.transform(product_features)
        
        return product_features.select("product_id", "content_features", "category", "brand", "price")
    
    def _create_user_profiles(self, interactions: DataFrame, product_features: DataFrame, 
                            user_features: DataFrame) -> DataFrame:
        """Create user preference profiles based on interaction history."""
        logger.info("Creating user preference profiles...")
        
        # Join interactions with product features
        interactions_with_features = interactions.join(
            product_features.select("product_id", "content_features", "category", "brand"),
            on="product_id",
            how="inner"
        )
        
        # Calculate user preferences for each category
        category_preferences = interactions_with_features.filter(
            F.col("interaction_type").isin(["purchase", "cart", "wishlist"])
        ).groupBy("user_id", "category").agg(
            F.count("*").alias("category_interactions"),
            F.avg("rating").alias("category_avg_rating"),
            F.sum("interaction_weight").alias("category_weight")
        )
        
        # Calculate user preferences for each brand
        brand_preferences = interactions_with_features.filter(
            F.col("interaction_type").isin(["purchase", "cart", "wishlist"])
        ).groupBy("user_id", "brand").agg(
            F.count("*").alias("brand_interactions"),
            F.avg("rating").alias("brand_avg_rating"),
            F.sum("interaction_weight").alias("brand_weight")
        )
        
        # Calculate user content vector (weighted average of interacted products)
        # Use avg rating and total weight as a simplified content vector proxy
        user_content_vectors = interactions_with_features.filter(
            F.col("interaction_type").isin(["purchase", "cart", "wishlist"])
        ).groupBy("user_id").agg(
            F.avg("rating").alias("avg_rating"),
            F.sum("interaction_weight").alias("total_weight"),
            F.count("*").alias("interaction_count")
        )

        # Pivot category preferences into columns
        category_features = category_preferences.groupBy("user_id").pivot(
            "category"
        ).agg(F.first("category_weight").alias("cat_weight"))

        # Pivot brand preferences into columns
        brand_features = brand_preferences.groupBy("user_id").pivot(
            "brand"
        ).agg(F.first("brand_weight").alias("brand_weight"))

        # Combine all user features
        user_profiles = user_content_vectors.join(
            category_features, on="user_id", how="left"
        ).join(
            brand_features, on="user_id", how="left"
        ).fillna(0)
        
        return user_profiles
    
    def _build_similarity_matrix(self, product_features: DataFrame) -> None:
        """Build product similarity matrix using content features."""
        logger.info("Building product similarity matrix...")
        
        # Collect product features for similarity calculation
        products_data = product_features.select("product_id", "content_features").collect()
        
        # Create product ID to index mapping
        self.product_id_to_index = {row.product_id: i for i, row in enumerate(products_data)}
        self.index_to_product_id = {i: row.product_id for i, row in enumerate(products_data)}
        
        # Extract feature vectors
        feature_vectors = [row.content_features.toArray() for row in products_data]
        
        # Calculate cosine similarity matrix
        num_products = len(feature_vectors)
        similarity_matrix = np.zeros((num_products, num_products))
        
        for i in range(num_products):
            for j in range(i, num_products):
                similarity = self._cosine_similarity(feature_vectors[i], feature_vectors[j])
                similarity_matrix[i][j] = similarity
                similarity_matrix[j][i] = similarity  # Symmetric matrix
        
        self.similarity_matrix = similarity_matrix
        logger.info(f"Built similarity matrix for {num_products} products")
    
    def _train_user_preference_model(self, user_profiles: DataFrame, product_features: DataFrame) -> None:
        """Train model to predict user preferences based on content features."""
        logger.info("Training user preference model...")
        
        # Prepare training data
        # For each user-product interaction, create a training example
        training_data = self._prepare_training_data(user_profiles, product_features)
        
        # Train linear regression model
        lr = LinearRegression(featuresCol="combined_features", 
                             labelCol="rating",
                             predictionCol="predicted_rating",
                             maxIter=100,
                             regParam=0.1,
                             elasticNetParam=0.8)
        
        self.user_profile_model = lr.fit(training_data)
        
        # Evaluate model
        predictions = self.user_profile_model.transform(training_data)
        evaluator = RegressionEvaluator(labelCol="rating", predictionCol="predicted_rating", metricName="rmse")
        rmse = evaluator.evaluate(predictions)
        
        logger.info(f"User preference model RMSE: {rmse:.4f}")
    
    def _prepare_training_data(self, user_profiles: DataFrame, product_features: DataFrame) -> DataFrame:
        """Prepare training data for user preference model."""
        # This is a simplified version - in practice, you'd create user-product pairs
        # with actual ratings as training examples
        
        # For demonstration, create synthetic training data
        # In a real implementation, you'd use actual user ratings
        
        # Sample some user-product pairs
        sample_users = user_profiles.select("user_id").limit(1000)
        sample_products = product_features.select("product_id", "content_features").limit(5000)
        
        # Create cross product (cartesian product)
        training_pairs = sample_users.crossJoin(sample_products)
        
        # Add user content vector
        training_pairs = training_pairs.join(
            user_profiles.select("user_id", "user_content_vector"),
            on="user_id",
            how="inner"
        )
        
        # Combine user and product features
        assembler = VectorAssembler(
            inputCols=["user_content_vector", "content_features"],
            outputCol="combined_features"
        )
        
        training_data = assembler.transform(training_pairs)
        
        # Add synthetic ratings (in practice, use actual ratings)
        training_data = training_data.withColumn(
            "rating",
            F.rand() * 4 + 1  # Random rating between 1 and 5
        )
        
        return training_data.select("user_id", "product_id", "combined_features", "rating")
    
    def _get_user_profile(self, user_id: str) -> Optional[Dict]:
        """Get user profile for recommendation generation."""
        if self.user_profiles_df is None:
            return None
        profile_rows = self.user_profiles_df.filter(
            F.col("user_id") == user_id
        ).collect()
        if not profile_rows:
            return None
        row = profile_rows[0]
        row_dict = row.asDict()
        # Extract preferred categories and brands from profile columns
        preferred_categories = []
        preferred_brands = []
        for field, value in row_dict.items():
            if field.endswith("_cat_weight") and value is not None and value > 0:
                preferred_categories.append(field.replace("_cat_weight", ""))
            if field.endswith("_brand_weight") and value is not None and value > 0:
                preferred_brands.append(field.replace("_brand_weight", ""))
        return {
            "user_id": user_id,
            "preferred_categories": preferred_categories if preferred_categories else ["kurta", "set"],
            "preferred_brands": preferred_brands if preferred_brands else ["amazon"],
            "price_sensitivity": 0.7,
            "avg_rating": row_dict.get("avg_rating", 3.0)
        }
    
    def _calculate_content_scores(self, user_profile: Dict, num_recommendations: int) -> DataFrame:
        """Calculate content-based scores for products."""
        # Use the trained product features if available
        if self.product_features_df is not None:
            products = self.product_features_df.select(
                "product_id", "category", "brand", "price"
            )
        else:
            products = self._get_popular_products(num_recommendations * 2)
            # Ensure popularity_score column exists for fallback data
            if "popularity_score" not in products.columns:
                products = products.withColumn("popularity_score", F.lit(0.5))

        # Score based on user preferences using actual category/brand matching
        preferred_cats = user_profile.get("preferred_categories", [])
        preferred_brands = user_profile.get("preferred_brands", [])

        scored_products = products.withColumn(
            "category_match",
            F.when(
                F.lit(True) if not preferred_cats else F.col("category").isin(preferred_cats),
                F.lit(0.8)
            ).otherwise(F.lit(0.2))
        ).withColumn(
            "brand_match",
            F.when(
                F.lit(True) if not preferred_brands else F.col("brand").isin(preferred_brands),
                F.lit(0.7)
            ).otherwise(F.lit(0.3))
        ).withColumn(
            "content_score",
            (F.col("category_match") + F.col("brand_match")) / 2.0
        )

        # Use popularity_score if available, else use content_score alone
        if "popularity_score" in scored_products.columns:
            scored_products = scored_products.withColumn(
                "final_score",
                F.col("content_score") * F.col("popularity_score")
            )
        else:
            scored_products = scored_products.withColumn(
                "final_score",
                F.col("content_score")
            )

        # Return top recommendations
        recommendations = scored_products.orderBy(F.desc("final_score")).limit(num_recommendations)

        return recommendations.select(
            "product_id", "category", "brand", "price", "final_score"
        ).withColumnRenamed("final_score", "score")
    
    def _get_popular_products(self, num_products: int) -> DataFrame:
        """Get popular products as fallback recommendations."""
        # In practice, this would load from a precomputed popularity table
        # For now, return dummy data
        
        from pyspark.sql import Row
        
        dummy_data = [
            Row(product_id=f"product_{i}", category="electronics", brand="apple", 
                price=999.99, popularity_score=0.9 - i*0.1)
            for i in range(min(num_products, 10))
        ]
        
        return self.spark.createDataFrame(dummy_data)
    
    def _cosine_similarity(self, vec1: np.ndarray, vec2: np.ndarray) -> float:
        """Calculate cosine similarity between two vectors."""
        dot_product = np.dot(vec1, vec2)
        norm1 = np.linalg.norm(vec1)
        norm2 = np.linalg.norm(vec2)
        
        if norm1 == 0 or norm2 == 0:
            return 0.0
        
        return dot_product / (norm1 * norm2)
    
    def get_similar_products(self, product_id: str, num_similar: int = 10) -> DataFrame:
        """Get similar products based on content features."""
        if self.similarity_matrix is None:
            raise ValueError("Similarity matrix not built. Call train() first.")
        
        if product_id not in self.product_id_to_index:
            logger.warning(f"Product {product_id} not found")
            return self.spark.createDataFrame([], schema="product_id STRING, similarity FLOAT")
        
        # Get similarity scores for the product
        product_index = self.product_id_to_index[product_id]
        similarities = self.similarity_matrix[product_index]
        
        # Get top similar products
        top_indices = np.argsort(similarities)[::-1][1:num_similar+1]  # Exclude self
        
        # Create result DataFrame
        similar_products = []
        for idx in top_indices:
            similar_product_id = self.index_to_product_id[idx]
            similarity_score = similarities[idx]
            similar_products.append((similar_product_id, float(similarity_score)))
        
        return self.spark.createDataFrame(
            similar_products, 
            schema="product_id STRING, similarity FLOAT"
        )


def create_spark_session() -> SparkSession:
    """Create and configure Spark session for content-based filtering."""
    return SparkSession.builder \
        .appName("ContentBasedFiltering") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.ml.feature.maxBins", "1000") \
        .getOrCreate()


if __name__ == "__main__":
    # Example usage
    spark = create_spark_session()
    
    # Initialize and train model
    cbf = ContentBasedFiltering(spark)
    cbf.train(
        "data/processed/user_interactions.parquet",
        "data/processed/products.parquet",
        "data/processed/user_features.parquet"
    )
    
    # Generate recommendations
    recommendations = cbf.recommend_products("user_123", 10)
    recommendations.show()
    
    # Get similar products
    similar_products = cbf.get_similar_products("product_456", 5)
    similar_products.show()
    
    spark.stop()
