"""
FastAPI main application for e-commerce recommendation system.
Provides REST API endpoints for recommendations and user interactions.
"""

from fastapi import FastAPI, HTTPException, Depends, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import List, Optional, Dict, Any
import logging
import asyncio
from datetime import datetime
import uvicorn

try:
    from ..algorithms.hybrid_recommender import HybridRecommender
    from ..utils.spark_manager import SparkManager
    from ..utils.metrics import MetricsCollector
    from ..utils.cache import RecommendationCache
except ImportError:
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))
    from src.algorithms.hybrid_recommender import HybridRecommender
    from src.utils.spark_manager import SparkManager
    from src.utils.metrics import MetricsCollector
    from src.utils.cache import RecommendationCache

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize FastAPI app
app = FastAPI(
    title="E-Commerce Recommendation API",
    description="Big data recommendation system using Hadoop, Spark, and hybrid algorithms",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global variables
spark_manager = None
hybrid_recommender = None
metrics_collector = None
cache = None

# Pydantic models
class RecommendationRequest(BaseModel):
    user_id: str = Field(..., description="User identifier")
    num_recommendations: int = Field(default=10, ge=1, le=100, description="Number of recommendations")
    strategy: str = Field(default="ensemble", description="Recommendation strategy")
    categories: Optional[List[str]] = Field(default=None, description="Preferred categories filter")
    price_range: Optional[Dict[str, float]] = Field(default=None, description="Price range filter")

class RecommendationResponse(BaseModel):
    user_id: str
    recommendations: List[Dict[str, Any]]
    strategy_used: str
    timestamp: datetime
    response_time_ms: float

class UserInteraction(BaseModel):
    user_id: str
    product_id: str
    interaction_type: str
    rating: Optional[float] = None
    session_id: Optional[str] = None
    device_type: Optional[str] = None
    timestamp: Optional[datetime] = None

class SimilarProductsRequest(BaseModel):
    product_id: str = Field(..., description="Product identifier")
    num_similar: int = Field(default=10, ge=1, le=50, description="Number of similar products")

class FeedbackRequest(BaseModel):
    user_id: str
    product_id: str
    recommendation_id: str
    feedback_type: str  # 'click', 'purchase', 'like', 'dislike'
    rating: Optional[float] = None
    timestamp: Optional[datetime] = None

class MetricsResponse(BaseModel):
    total_requests: int
    avg_response_time: float
    cache_hit_rate: float
    recommendation_accuracy: float
    system_health: str

# Startup event
@app.on_event("startup")
async def startup_event():
    """Initialize services on application startup."""
    global spark_manager, hybrid_recommender, metrics_collector, cache
    
    logger.info("Starting E-Commerce Recommendation API...")
    
    try:
        # Initialize Spark manager
        spark_manager = SparkManager()
        await spark_manager.initialize()
        
        # Initialize hybrid recommender
        hybrid_recommender = HybridRecommender(spark_manager.get_spark_session())
        await hybrid_recommender.load_models()
        
        # Initialize metrics collector
        metrics_collector = MetricsCollector()
        await metrics_collector.initialize()
        
        # Initialize cache
        cache = RecommendationCache()
        await cache.initialize()
        
        logger.info("All services initialized successfully")
        
    except Exception as e:
        logger.error(f"Failed to initialize services: {e}")
        raise

# Shutdown event
@app.on_event("shutdown")
async def shutdown_event():
    """Clean up resources on application shutdown."""
    global spark_manager, hybrid_recommender, metrics_collector, cache
    
    logger.info("Shutting down E-Commerce Recommendation API...")
    
    try:
        if spark_manager:
            await spark_manager.cleanup()
        if metrics_collector:
            await metrics_collector.cleanup()
        if cache:
            await cache.cleanup()
        
        logger.info("All services shut down successfully")
        
    except Exception as e:
        logger.error(f"Error during shutdown: {e}")

# API Endpoints
@app.get("/", response_model=Dict[str, str])
async def root():
    """Root endpoint with API information."""
    return {
        "message": "E-Commerce Recommendation API",
        "version": "1.0.0",
        "status": "running",
        "docs": "/docs"
    }

@app.get("/health")
async def health_check():
    """Health check endpoint."""
    try:
        # Check if all services are running
        services_status = {
            "spark": spark_manager.is_healthy() if spark_manager else False,
            "recommender": hybrid_recommender is not None,
            "metrics": metrics_collector.is_healthy() if metrics_collector else False,
            "cache": cache.is_healthy() if cache else False
        }
        
        overall_status = "healthy" if all(services_status.values()) else "degraded"
        
        return {
            "status": overall_status,
            "services": services_status,
            "timestamp": datetime.now()
        }
        
    except Exception as e:
        logger.error(f"Health check failed: {e}")
        return JSONResponse(
            status_code=503,
            content={
                "status": "unhealthy",
                "error": str(e),
                "timestamp": datetime.now()
            }
        )

@app.post("/recommendations", response_model=RecommendationResponse)
async def get_recommendations(
    request: RecommendationRequest,
    background_tasks: BackgroundTasks
):
    """
    Get personalized recommendations for a user.
    
    - **user_id**: User identifier
    - **num_recommendations**: Number of recommendations to return (1-100)
    - **strategy**: Recommendation strategy (ensemble, switching, cascade, weighted)
    - **categories**: Optional category filter
    - **price_range**: Optional price range filter
    """
    start_time = datetime.now()
    
    try:
        # Check cache first
        cache_key = f"rec_{request.user_id}_{request.strategy}_{request.num_recommendations}"
        cached_result = await cache.get(cache_key)
        
        if cached_result:
            logger.info(f"Cache hit for user {request.user_id}")
            response_time = (datetime.now() - start_time).total_seconds() * 1000
            await metrics_collector.record_cache_hit()
            
            return RecommendationResponse(
                user_id=request.user_id,
                recommendations=cached_result["recommendations"],
                strategy_used=cached_result["strategy_used"],
                timestamp=cached_result["timestamp"],
                response_time_ms=response_time
            )
        
        # Generate recommendations
        logger.info(f"Generating recommendations for user {request.user_id}")
        
        recommendations_df = hybrid_recommender.recommend(
            user_id=request.user_id,
            num_recommendations=request.num_recommendations,
            strategy=request.strategy
        )
        
        # Convert DataFrame to list of dictionaries
        recommendations = []
        for row in recommendations_df.collect():
            rec = {
                "product_id": row.product_id,
                "score": float(row.score),
                "category": row.category,
                "brand": row.brand,
                "price": float(row.price),
                "recommendation_type": getattr(row, 'recommendation_type', 'hybrid')
            }
            
            # Apply filters if provided
            if request.categories and rec["category"] not in request.categories:
                continue
            
            if request.price_range:
                min_price = request.price_range.get("min", 0)
                max_price = request.price_range.get("max", float('inf'))
                if not (min_price <= rec["price"] <= max_price):
                    continue
            
            recommendations.append(rec)
        
        # Ensure we have enough recommendations
        if len(recommendations) < request.num_recommendations:
            logger.warning(f"Only {len(recommendations)} recommendations generated for user {request.user_id}")
        
        response_time = (datetime.now() - start_time).total_seconds() * 1000
        
        # Cache the result
        cache_data = {
            "recommendations": recommendations[:request.num_recommendations],
            "strategy_used": request.strategy,
            "timestamp": datetime.now()
        }
        await cache.set(cache_key, cache_data, ttl=3600)  # Cache for 1 hour
        
        # Record metrics
        await metrics_collector.record_recommendation_request(
            user_id=request.user_id,
            strategy=request.strategy,
            num_recommendations=len(recommendations),
            response_time=response_time
        )
        
        # Log recommendation generation in background
        background_tasks.add_task(
            log_recommendation_generation,
            request.user_id,
            request.strategy,
            len(recommendations),
            response_time
        )
        
        return RecommendationResponse(
            user_id=request.user_id,
            recommendations=recommendations[:request.num_recommendations],
            strategy_used=request.strategy,
            timestamp=datetime.now(),
            response_time_ms=response_time
        )
        
    except Exception as e:
        logger.error(f"Error generating recommendations for user {request.user_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to generate recommendations: {str(e)}")

@app.get("/recommendations/user/{user_id}", response_model=RecommendationResponse)
async def get_user_recommendations(
    user_id: str,
    num_recommendations: int = 10,
    strategy: str = "ensemble"
):
    """Get recommendations for a specific user using path parameters."""
    request = RecommendationRequest(
        user_id=user_id,
        num_recommendations=num_recommendations,
        strategy=strategy
    )
    return await get_recommendations(request, BackgroundTasks())

@app.post("/similar-products", response_model=List[Dict[str, Any]])
async def get_similar_products(request: SimilarProductsRequest):
    """
    Get similar products based on content features.
    
    - **product_id**: Product identifier
    - **num_similar**: Number of similar products to return (1-50)
    """
    try:
        logger.info(f"Finding {request.num_similar} similar products for {request.product_id}")
        
        similar_products_df = hybrid_recommender.get_similar_products(
            product_id=request.product_id,
            num_similar=request.num_similar
        )
        
        # Convert to list of dictionaries
        similar_products = []
        for row in similar_products_df.collect():
            product_info = hybrid_recommender._get_product_info(row.product_id)
            similar_product = {
                "product_id": row.product_id,
                "similarity_score": float(row.similarity),
                "category": product_info.get("category", "unknown"),
                "brand": product_info.get("brand", "unknown"),
                "price": product_info.get("price", 0.0)
            }
            similar_products.append(similar_product)
        
        await metrics_collector.record_similar_products_request(
            product_id=request.product_id,
            num_similar=len(similar_products)
        )
        
        return similar_products
        
    except Exception as e:
        logger.error(f"Error finding similar products for {request.product_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to find similar products: {str(e)}")

@app.post("/interactions")
async def record_interaction(interaction: UserInteraction):
    """
    Record a user interaction for real-time learning.
    
    - **user_id**: User identifier
    - **product_id**: Product identifier
    - **interaction_type**: Type of interaction (view, click, purchase, etc.)
    - **rating**: Optional rating (1-5)
    - **session_id**: Optional session identifier
    - **device_type**: Optional device type
    - **timestamp**: Optional timestamp (defaults to now)
    """
    try:
        # Set timestamp if not provided
        if not interaction.timestamp:
            interaction.timestamp = datetime.now()
        
        logger.info(f"Recording interaction: {interaction.interaction_type} for user {interaction.user_id}")
        
        # Validate interaction type
        valid_types = ["view", "click", "purchase", "cart", "wishlist", "review", "rating"]
        if interaction.interaction_type not in valid_types:
            raise HTTPException(status_code=400, detail=f"Invalid interaction type. Must be one of: {valid_types}")
        
        # Validate rating if provided
        if interaction.rating and not (1 <= interaction.rating <= 5):
            raise HTTPException(status_code=400, detail="Rating must be between 1 and 5")
        
        # Record interaction (in practice, this would go to Kafka)
        await record_user_interaction(interaction)
        
        # Update user cache if needed
        await cache.invalidate_user_cache(interaction.user_id)
        
        await metrics_collector.record_interaction(interaction)
        
        return {
            "status": "success",
            "message": "Interaction recorded successfully",
            "timestamp": datetime.now()
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error recording interaction: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to record interaction: {str(e)}")

@app.post("/feedback")
async def record_feedback(feedback: FeedbackRequest):
    """
    Record user feedback on recommendations.
    
    - **user_id**: User identifier
    - **product_id**: Product identifier
    - **recommendation_id**: Recommendation identifier
    - **feedback_type**: Type of feedback (click, purchase, like, dislike)
    - **rating**: Optional rating (1-5)
    - **timestamp**: Optional timestamp (defaults to now)
    """
    try:
        if not feedback.timestamp:
            feedback.timestamp = datetime.now()
        
        logger.info(f"Recording feedback: {feedback.feedback_type} for user {feedback.user_id}")
        
        # Validate feedback type
        valid_types = ["click", "purchase", "like", "dislike", "not_interested"]
        if feedback.feedback_type not in valid_types:
            raise HTTPException(status_code=400, detail=f"Invalid feedback type. Must be one of: {valid_types}")
        
        # Record feedback
        await record_recommendation_feedback(feedback)
        
        # Update metrics
        await metrics_collector.record_feedback(feedback)
        
        return {
            "status": "success",
            "message": "Feedback recorded successfully",
            "timestamp": datetime.now()
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error recording feedback: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to record feedback: {str(e)}")

@app.get("/explanation/{user_id}/{product_id}")
async def get_recommendation_explanation(user_id: str, product_id: str):
    """Get explanation for why a product was recommended to a user."""
    try:
        explanation = hybrid_recommender.get_recommendation_explanation(user_id, product_id)
        
        return {
            "user_id": user_id,
            "product_id": product_id,
            "explanation": explanation,
            "timestamp": datetime.now()
        }
        
    except Exception as e:
        logger.error(f"Error generating explanation: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to generate explanation: {str(e)}")

@app.get("/metrics", response_model=MetricsResponse)
async def get_metrics():
    """Get system performance metrics."""
    try:
        metrics_data = await metrics_collector.get_metrics()
        
        return MetricsResponse(
            total_requests=metrics_data.get("total_requests", 0),
            avg_response_time=metrics_data.get("avg_response_time", 0.0),
            cache_hit_rate=metrics_data.get("cache_hit_rate", 0.0),
            recommendation_accuracy=metrics_data.get("recommendation_accuracy", 0.0),
            system_health=metrics_data.get("system_health", "unknown")
        )
        
    except Exception as e:
        logger.error(f"Error getting metrics: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get metrics: {str(e)}")

# Background tasks
async def log_recommendation_generation(user_id: str, strategy: str, num_recommendations: int, response_time: float):
    """Log recommendation generation for analytics."""
    logger.info(f"Generated {num_recommendations} recommendations for user {user_id} "
               f"using {strategy} strategy in {response_time:.2f}ms")

async def record_user_interaction(interaction: UserInteraction):
    """Record user interaction to data pipeline."""
    # In practice, this would send to Kafka
    logger.debug(f"Recording interaction: {interaction}")

async def record_recommendation_feedback(feedback: FeedbackRequest):
    """Record recommendation feedback to data pipeline."""
    # In practice, this would send to Kafka
    logger.debug(f"Recording feedback: {feedback}")

# Error handlers
@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler."""
    logger.error(f"Unhandled exception: {exc}")
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"}
    )

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
