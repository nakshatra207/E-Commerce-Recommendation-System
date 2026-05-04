"""
Simplified FastAPI application for e-commerce recommendation system.
Demonstrates the API functionality without requiring Spark/Hadoop setup.
"""

import json
import random
import pandas as pd
import numpy as np
import base64
import io
from datetime import datetime
from typing import List, Dict, Any, Optional
from fastapi import FastAPI, HTTPException, BackgroundTasks, UploadFile, File
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
import uvicorn
import logging
import sys
import os
from sklearn.metrics.pairwise import cosine_similarity
try:
    from pymongo import MongoClient
except Exception:  # pragma: no cover - optional runtime dependency
    MongoClient = None

# Add analytics path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'analytics'))
from data_insights import DataInsightsGenerator

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize FastAPI app
app = FastAPI(
    title="E-Commerce Recommendation API (Demo)",
    description="Simplified recommendation system API for demonstration",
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

# Load processed data
try:
    with open("data/processed/products.json", "r") as f:
        products_data = json.load(f)
    with open("data/processed/user_interactions.json", "r") as f:
        interactions_data = json.load(f)
    logger.info(f"Loaded {len(products_data)} products and {len(interactions_data)} interactions")
except Exception as e:
    logger.error(f"Error loading data: {e}")
    products_data = []
    interactions_data = []

products_df = pd.DataFrame(products_data)
interactions_df = pd.DataFrame(interactions_data)

if not interactions_df.empty:
    if "interaction_weight" not in interactions_df.columns:
        weight_map = {
            "view": 1.0,
            "click": 2.0,
            "cart": 3.0,
            "wishlist": 2.5,
            "purchase": 5.0,
            "review": 4.0,
            "rating": 3.5,
        }
        interactions_df["interaction_weight"] = interactions_df["interaction_type"].map(weight_map).fillna(1.0)
    interactions_df["interaction_weight"] = pd.to_numeric(interactions_df["interaction_weight"], errors="coerce").fillna(1.0)

mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
mongo_db_name = os.getenv("MONGO_DB", "ecommerce_recsys")
mongo_collection_name = os.getenv("MONGO_COLLECTION", "interactions")


def _get_mongo_collection():
    """Return MongoDB collection handle, or None when unavailable."""
    if MongoClient is None:
        return None
    try:
        client = MongoClient(mongo_uri, serverSelectionTimeoutMS=1000)
        client.admin.command("ping")
        return client[mongo_db_name][mongo_collection_name]
    except Exception:
        return None

# Pydantic models
class RecommendationRequest(BaseModel):
    user_id: str = Field(..., description="User identifier")
    num_recommendations: int = Field(default=10, ge=1, le=50, description="Number of recommendations")
    strategy: str = Field(default="simple", description="Recommendation strategy")
    categories: Optional[List[str]] = Field(default=None, description="Preferred categories filter")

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

class SimilarProductsRequest(BaseModel):
    product_id: str = Field(..., description="Product identifier")
    num_similar: int = Field(default=5, ge=1, le=20, description="Number of similar products")

class CSVUploadResponse(BaseModel):
    success: bool
    message: str
    insights: Optional[Dict[str, Any]] = None


class RecommendationComparisonResponse(BaseModel):
    user_id: str
    num_recommendations: int
    collaborative_filtering: List[Dict[str, Any]]
    content_based_filtering: List[Dict[str, Any]]
    hybrid: List[Dict[str, Any]]
    timestamp: datetime

# Simple recommendation logic
def get_user_preferences(user_id: str) -> Dict:
    """Get user preferences based on interaction history."""
    user_interactions = [i for i in interactions_data if i['user_id'] == user_id]
    
    if not user_interactions:
        return {"preferred_categories": [], "preferred_brands": [], "price_range": [0, 1000]}
    
    # Analyze user's interaction patterns
    categories = {}
    brands = {}
    prices = []
    
    for interaction in user_interactions:
        product = next((p for p in products_data if p['product_id'] == interaction['product_id']), None)
        if product:
            category = product['category']
            brand = product['brand']
            price = product['price']
            
            # Weight by interaction type
            weight = interaction.get('interaction_weight', 1.0)
            
            categories[category] = categories.get(category, 0) + weight
            brands[brand] = brands.get(brand, 0) + weight
            prices.append(price)
    
    # Get top preferences
    top_categories = sorted(categories.items(), key=lambda x: x[1], reverse=True)[:3]
    top_brands = sorted(brands.items(), key=lambda x: x[1], reverse=True)[:3]
    
    price_min = min(prices) if prices else 0
    price_max = max(prices) if prices else 1000
    
    return {
        "preferred_categories": [cat for cat, _ in top_categories],
        "preferred_brands": [brand for brand, _ in top_brands],
        "price_range": [price_min * 0.8, price_max * 1.2]
    }

def get_recommendations_for_user(user_id: str, num_recommendations: int, 
                              categories: Optional[List[str]] = None) -> List[Dict]:
    """Generate recommendations for a user."""
    user_prefs = get_user_preferences(user_id)
    
    # Get products user hasn't interacted with
    user_product_ids = set(i['product_id'] for i in interactions_data if i['user_id'] == user_id)
    candidate_products = [p for p in products_data if p['product_id'] not in user_product_ids]
    
    # Score products based on user preferences
    scored_products = []
    for product in candidate_products:
        score = 0.0
        
        # Category preference
        if product['category'] in user_prefs['preferred_categories']:
            score += 0.4
        
        # Brand preference
        if product['brand'] in user_prefs['preferred_brands']:
            score += 0.3
        
        # Price preference
        price_min, price_max = user_prefs['price_range']
        if price_min <= product['price'] <= price_max:
            score += 0.2
        
        # Add some randomness
        score += random.uniform(0, 0.1)
        
        # Apply category filter if specified
        if categories and product['category'] not in categories:
            continue
        
        scored_products.append({
            "product_id": product['product_id'],
            "score": score,
            "category": product['category'],
            "brand": product['brand'],
            "price": product['price'],
            "description": product['description']
        })
    
    # Sort by score and return top recommendations
    scored_products.sort(key=lambda x: x['score'], reverse=True)
    return scored_products[:num_recommendations]


def _build_user_item_matrix() -> pd.DataFrame:
    """Build user-item matrix from historical interactions."""
    if interactions_df.empty:
        return pd.DataFrame()
    matrix = interactions_df.pivot_table(
        index="user_id",
        columns="product_id",
        values="interaction_weight",
        aggfunc="sum",
        fill_value=0.0,
    )
    return matrix


def get_collaborative_recommendations_for_user(
    user_id: str,
    num_recommendations: int,
    categories: Optional[List[str]] = None,
) -> List[Dict]:
    """User-based collaborative filtering using cosine similarity."""
    if interactions_df.empty or products_df.empty:
        return []

    user_item_matrix = _build_user_item_matrix()
    if user_item_matrix.empty or user_id not in user_item_matrix.index:
        return get_recommendations_for_user(user_id, num_recommendations, categories)

    similarities = cosine_similarity(user_item_matrix)
    sim_df = pd.DataFrame(similarities, index=user_item_matrix.index, columns=user_item_matrix.index)
    target_sim = sim_df.loc[user_id].drop(labels=[user_id], errors="ignore")
    top_neighbors = target_sim.sort_values(ascending=False).head(25)

    if top_neighbors.empty:
        return get_recommendations_for_user(user_id, num_recommendations, categories)

    seen_products = set(
        interactions_df.loc[interactions_df["user_id"] == user_id, "product_id"].astype(str).tolist()
    )

    weighted_scores = pd.Series(0.0, index=user_item_matrix.columns)
    similarity_total = top_neighbors.sum()
    if similarity_total <= 0:
        return get_recommendations_for_user(user_id, num_recommendations, categories)

    for neighbor_id, similarity in top_neighbors.items():
        weighted_scores += similarity * user_item_matrix.loc[neighbor_id]
    weighted_scores = weighted_scores / similarity_total
    weighted_scores = weighted_scores.drop(labels=list(seen_products), errors="ignore")
    weighted_scores = weighted_scores[weighted_scores > 0].sort_values(ascending=False)

    if weighted_scores.empty:
        return get_recommendations_for_user(user_id, num_recommendations, categories)

    products_map = products_df.set_index("product_id").to_dict("index")
    recommendations = []
    for product_id, score in weighted_scores.head(num_recommendations * 3).items():
        product = products_map.get(product_id)
        if not product:
            continue
        if categories and product.get("category") not in categories:
            continue
        recommendations.append(
            {
                "product_id": product_id,
                "score": float(score),
                "category": product.get("category", "unknown"),
                "brand": product.get("brand", "unknown"),
                "price": float(product.get("price", 0) or 0),
                "description": product.get("description", ""),
                "model": "collaborative_filtering",
            }
        )
        if len(recommendations) >= num_recommendations:
            break

    return recommendations


def get_content_based_recommendations_for_user(
    user_id: str,
    num_recommendations: int,
    categories: Optional[List[str]] = None,
) -> List[Dict]:
    """Content-based recommendations from user's interacted product attributes."""
    if interactions_df.empty or products_df.empty:
        return []

    user_interactions = interactions_df[interactions_df["user_id"] == user_id]
    if user_interactions.empty:
        return get_recommendations_for_user(user_id, num_recommendations, categories)

    merged = user_interactions.merge(
        products_df[["product_id", "category", "brand", "price"]],
        on="product_id",
        how="left",
        suffixes=("_interaction", "_product"),
    )
    merged["interaction_weight"] = pd.to_numeric(merged["interaction_weight"], errors="coerce").fillna(1.0)

    category_pref = merged.groupby("category")["interaction_weight"].sum().to_dict()
    brand_pref = merged.groupby("brand")["interaction_weight"].sum().to_dict()
    price_col = "price_product" if "price_product" in merged.columns else "price"
    min_price = merged[price_col].quantile(0.1) if not merged[price_col].dropna().empty else 0
    max_price = merged[price_col].quantile(0.9) if not merged[price_col].dropna().empty else float("inf")
    seen_products = set(user_interactions["product_id"].astype(str).tolist())

    candidates = products_df[~products_df["product_id"].astype(str).isin(seen_products)].copy()
    if categories:
        candidates = candidates[candidates["category"].isin(categories)]

    if candidates.empty:
        return []

    def _score(row: pd.Series) -> float:
        score = 0.0
        score += float(category_pref.get(row.get("category"), 0.0)) * 1.0
        score += float(brand_pref.get(row.get("brand"), 0.0)) * 0.8
        price_val = row.get("price")
        if pd.notna(price_val) and min_price <= price_val <= max_price:
            score += 2.0
        return score

    candidates["score"] = candidates.apply(_score, axis=1)
    ranked = candidates.sort_values("score", ascending=False).head(num_recommendations)

    return [
        {
            "product_id": str(row["product_id"]),
            "score": float(row["score"]),
            "category": row.get("category", "unknown"),
            "brand": row.get("brand", "unknown"),
            "price": float(row.get("price", 0) or 0),
            "description": row.get("description", ""),
            "model": "content_based_filtering",
        }
        for _, row in ranked.iterrows()
    ]


def get_hybrid_recommendations_for_user(
    user_id: str,
    num_recommendations: int,
    categories: Optional[List[str]] = None,
) -> List[Dict]:
    """Hybrid recommender by combining collaborative and content-based scores."""
    collaborative = get_collaborative_recommendations_for_user(user_id, num_recommendations * 2, categories)
    content_based = get_content_based_recommendations_for_user(user_id, num_recommendations * 2, categories)

    combined: Dict[str, Dict[str, Any]] = {}
    for rec in collaborative:
        pid = rec["product_id"]
        combined[pid] = {**rec, "score": float(rec["score"]) * 0.6, "model": "hybrid"}
    for rec in content_based:
        pid = rec["product_id"]
        if pid in combined:
            combined[pid]["score"] += float(rec["score"]) * 0.4
        else:
            combined[pid] = {**rec, "score": float(rec["score"]) * 0.4, "model": "hybrid"}

    ranked = sorted(combined.values(), key=lambda x: x["score"], reverse=True)
    return ranked[:num_recommendations]


def get_recommendation_comparison(
    user_id: str,
    num_recommendations: int,
    categories: Optional[List[str]] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    """Return side-by-side recommendation results for all strategies."""
    collaborative = get_collaborative_recommendations_for_user(
        user_id=user_id,
        num_recommendations=num_recommendations,
        categories=categories,
    )
    content_based = get_content_based_recommendations_for_user(
        user_id=user_id,
        num_recommendations=num_recommendations,
        categories=categories,
    )
    hybrid = get_hybrid_recommendations_for_user(
        user_id=user_id,
        num_recommendations=num_recommendations,
        categories=categories,
    )
    return {
        "collaborative_filtering": collaborative,
        "content_based_filtering": content_based,
        "hybrid": hybrid,
    }

def get_similar_products(product_id: str, num_similar: int) -> List[Dict]:
    """Get similar products based on category and price."""
    target_product = next((p for p in products_data if p['product_id'] == product_id), None)
    
    if not target_product:
        return []
    
    # Find products in same category with similar price
    similar_products = []
    for product in products_data:
        if product['product_id'] == product_id:
            continue
        
        # Calculate similarity score
        score = 0.0
        
        # Same category
        if product['category'] == target_product['category']:
            score += 0.6
        
        # Same brand
        if product['brand'] == target_product['brand']:
            score += 0.3
        
        # Price similarity
        price_ratio = min(product['price'], target_product['price']) / max(product['price'], target_product['price'])
        score += price_ratio * 0.1
        
        similar_products.append({
            "product_id": product['product_id'],
            "similarity_score": score,
            "category": product['category'],
            "brand": product['brand'],
            "price": product['price'],
            "description": product['description']
        })
    
    # Sort by similarity and return top results
    similar_products.sort(key=lambda x: x['similarity_score'], reverse=True)
    return similar_products[:num_similar]

# API Endpoints
@app.get("/")
async def root():
    """Root endpoint with API information."""
    return {
        "message": "E-Commerce Recommendation API (Demo)",
        "version": "1.0.0",
        "status": "running",
        "data_loaded": len(products_data) > 0,
        "docs": "/docs"
    }

@app.get("/health")
async def health_check():
    """Health check endpoint."""
    return {
        "status": "healthy",
        "timestamp": datetime.now(),
        "products_count": len(products_data),
        "interactions_count": len(interactions_data)
    }

@app.post("/recommendations", response_model=RecommendationResponse)
async def get_recommendations(request: RecommendationRequest):
    """Get personalized recommendations for a user."""
    start_time = datetime.now()
    
    try:
        strategy = request.strategy.lower().strip()
        if strategy in {"collaborative", "collaborative_filtering", "cf"}:
            recommendations = get_collaborative_recommendations_for_user(
                user_id=request.user_id,
                num_recommendations=request.num_recommendations,
                categories=request.categories
            )
            strategy_used = "collaborative_filtering"
        elif strategy in {"content", "content_based", "content_based_filtering", "cb"}:
            recommendations = get_content_based_recommendations_for_user(
                user_id=request.user_id,
                num_recommendations=request.num_recommendations,
                categories=request.categories
            )
            strategy_used = "content_based_filtering"
        else:
            recommendations = get_hybrid_recommendations_for_user(
                user_id=request.user_id,
                num_recommendations=request.num_recommendations,
                categories=request.categories
            )
            strategy_used = "hybrid"
        
        response_time = (datetime.now() - start_time).total_seconds() * 1000
        
        return RecommendationResponse(
            user_id=request.user_id,
            recommendations=recommendations,
            strategy_used=strategy_used,
            timestamp=datetime.now(),
            response_time_ms=response_time
        )
        
    except Exception as e:
        logger.error(f"Error generating recommendations: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to generate recommendations: {str(e)}")

@app.get("/recommendations/user/{user_id}")
async def get_user_recommendations(user_id: str, num_recommendations: int = 10):
    """Get recommendations for a specific user using path parameters."""
    request = RecommendationRequest(user_id=user_id, num_recommendations=num_recommendations)
    return await get_recommendations(request)


@app.get("/recommendations/compare/{user_id}", response_model=RecommendationComparisonResponse)
async def compare_recommendation_strategies(
    user_id: str,
    num_recommendations: int = 10,
    categories: Optional[List[str]] = None,
):
    """Return collaborative, content-based, and hybrid recommendations together."""
    try:
        comparison = get_recommendation_comparison(
            user_id=user_id,
            num_recommendations=num_recommendations,
            categories=categories,
        )
        return RecommendationComparisonResponse(
            user_id=user_id,
            num_recommendations=num_recommendations,
            collaborative_filtering=comparison["collaborative_filtering"],
            content_based_filtering=comparison["content_based_filtering"],
            hybrid=comparison["hybrid"],
            timestamp=datetime.now(),
        )
    except Exception as e:
        logger.error(f"Error comparing recommendation strategies for user {user_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to compare recommendations: {str(e)}")

@app.post("/similar-products")
async def get_similar_products_endpoint(request: SimilarProductsRequest):
    """Get similar products based on content features."""
    try:
        similar_products = get_similar_products(request.product_id, request.num_similar)
        return similar_products
    except Exception as e:
        logger.error(f"Error finding similar products: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to find similar products: {str(e)}")

@app.post("/interactions")
async def record_interaction(interaction: UserInteraction):
    """Record a user interaction."""
    try:
        logger.info(f"Recorded interaction: {interaction.interaction_type} for user {interaction.user_id}")

        collection = _get_mongo_collection()
        if collection is not None:
            collection.insert_one(
                {
                    "user_id": interaction.user_id,
                    "product_id": interaction.product_id,
                    "interaction_type": interaction.interaction_type,
                    "rating": interaction.rating,
                    "session_id": interaction.session_id,
                    "device_type": interaction.device_type,
                    "timestamp": datetime.now().isoformat(),
                    "source": "api",
                }
            )
        
        return {
            "status": "success",
            "message": "Interaction recorded successfully",
            "timestamp": datetime.now()
        }
    except Exception as e:
        logger.error(f"Error recording interaction: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to record interaction: {str(e)}")

@app.get("/products")
async def get_products(category: Optional[str] = None, limit: int = 50):
    """Get product catalog with optional filtering."""
    try:
        products = products_data
        
        if category:
            products = [p for p in products if p['category'] == category]
        
        # Random sample for demonstration
        if len(products) > limit:
            products = random.sample(products, limit)
        
        return {
            "products": products,
            "total_count": len(products),
            "category_filter": category
        }
    except Exception as e:
        logger.error(f"Error getting products: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get products: {str(e)}")

@app.get("/users")
async def get_users(limit: int = 100):
    """Get list of users."""
    try:
        user_ids = list(set(i['user_id'] for i in interactions_data))
        
        if len(user_ids) > limit:
            user_ids = random.sample(user_ids, limit)
        
        return {
            "users": [{"user_id": uid} for uid in user_ids],
            "total_count": len(user_ids)
        }
    except Exception as e:
        logger.error(f"Error getting users: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get users: {str(e)}")

@app.post("/upload-csv", response_model=CSVUploadResponse)
async def upload_csv_for_insights(file: UploadFile = File(...)):
    """Upload CSV file and generate comprehensive insights."""
    try:
        # Validate file type
        if not file.filename.endswith('.csv'):
            return CSVUploadResponse(
                success=False,
                message="Please upload a CSV file"
            )
        
        # Read file content
        content = await file.read()
        
        # Check file size (limit to 100MB)
        if len(content) > 100 * 1024 * 1024:
            return CSVUploadResponse(
                success=False,
                message="File size too large. Please upload files smaller than 100MB"
            )
        
        # Encode content to base64
        file_content = base64.b64encode(content).decode()
        
        # Generate insights
        generator = DataInsightsGenerator()
        insights = generator.analyze_csv(file_content, file.filename)
        
        if "error" in insights:
            return CSVUploadResponse(
                success=False,
                message=f"Error analyzing file: {insights['error']}"
            )
        
        return CSVUploadResponse(
            success=True,
            message=f"Successfully analyzed {file.filename}",
            insights=insights
        )
        
    except Exception as e:
        logger.error(f"Error uploading CSV: {e}")
        return CSVUploadResponse(
            success=False,
            message=f"Error processing file: {str(e)}"
        )

@app.get("/stats")
async def get_system_stats():
    """Get system statistics."""
    try:
        # Calculate basic statistics
        total_users = len(set(i['user_id'] for i in interactions_data))
        total_products = len(products_data)
        total_interactions = len(interactions_data)
        
        # Category distribution
        category_counts = {}
        for product in products_data:
            category_counts[product['category']] = category_counts.get(product['category'], 0) + 1
        
        # Interaction types
        interaction_types = {}
        for interaction in interactions_data:
            itype = interaction['interaction_type']
            interaction_types[itype] = interaction_types.get(itype, 0) + 1
        
        return {
            "total_users": total_users,
            "total_products": total_products,
            "total_interactions": total_interactions,
            "categories": category_counts,
            "interaction_types": interaction_types,
            "timestamp": datetime.now()
        }
    except Exception as e:
        logger.error(f"Error getting stats: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get stats: {str(e)}")

@app.get("/insights-dashboard", response_class=HTMLResponse)
async def insights_dashboard():
    """Serve the data insights dashboard."""
    try:
        with open("monitoring/insights_dashboard.html", "r") as f:
            return HTMLResponse(content=f.read())
    except FileNotFoundError:
        return HTMLResponse(content="<h1>Insights Dashboard Not Found</h1>", status_code=404)

if __name__ == "__main__":
    logger.info("Starting E-Commerce Recommendation API (Demo)")
    logger.info(f"Loaded {len(products_data)} products")
    logger.info(f"Loaded {len(interactions_data)} interactions")
    logger.info("API available at: http://localhost:8000")
    logger.info("Documentation available at: http://localhost:8000/docs")
    logger.info("Data Insights Dashboard: http://localhost:8000/insights-dashboard")
    
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        log_level="info"
    )
