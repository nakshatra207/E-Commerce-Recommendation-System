"""
Redis-based cache for the e-commerce recommendation system.
Provides fast access to frequently requested recommendations and user data.
"""

import json
import logging
import pickle
from typing import Any, Dict, List, Optional, Union
from datetime import datetime, timedelta
import asyncio
import redis.asyncio as redis
from dataclasses import asdict

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class RecommendationCache:
    """Redis-based cache for recommendations and user data."""
    
    def __init__(self, redis_host: str = "localhost", redis_port: int = 6379, 
                 redis_db: int = 0, password: Optional[str] = None):
        self.redis_host = redis_host
        self.redis_port = redis_port
        self.redis_db = redis_db
        self.password = password
        self.redis_client: Optional[redis.Redis] = None
        self.is_initialized = False
        
        # Cache key prefixes
        self.RECOMMENDATION_PREFIX = "rec:"
        self.USER_PROFILE_PREFIX = "user:"
        self.SIMILAR_PRODUCTS_PREFIX = "similar:"
        self.METRICS_PREFIX = "metrics:"
        
        # Default TTL values (in seconds)
        self.DEFAULT_TTL = 3600  # 1 hour
        self.USER_PROFILE_TTL = 7200  # 2 hours
        self.SIMILAR_PRODUCTS_TTL = 14400  # 4 hours
        self.METRICS_TTL = 300  # 5 minutes
    
    async def initialize(self) -> None:
        """Initialize Redis connection."""
        if self.is_initialized:
            logger.warning("Cache already initialized")
            return
        
        try:
            logger.info("Initializing Redis cache...")
            
            # Create Redis client
            self.redis_client = redis.Redis(
                host=self.redis_host,
                port=self.redis_port,
                db=self.redis_db,
                password=self.password,
                decode_responses=False,  # Handle binary data
                socket_connect_timeout=5,
                socket_timeout=5,
                retry_on_timeout=True
            )
            
            # Test connection
            await self.redis_client.ping()
            
            self.is_initialized = True
            logger.info("Redis cache initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Redis cache: {e}")
            raise
    
    async def get(self, key: str) -> Optional[Any]:
        """Get value from cache."""
        if not self.is_initialized or not self.redis_client:
            logger.warning("Cache not initialized")
            return None
        
        try:
            # Get raw data from Redis
            raw_data = await self.redis_client.get(key)
            
            if raw_data is None:
                return None
            
            # Deserialize data
            try:
                # Try JSON first (for simple data)
                return json.loads(raw_data)
            except (json.JSONDecodeError, UnicodeDecodeError):
                # Fall back to pickle (for complex objects)
                return pickle.loads(raw_data)
                
        except Exception as e:
            logger.error(f"Error getting key {key} from cache: {e}")
            return None
    
    async def set(self, key: str, value: Any, ttl: Optional[int] = None) -> bool:
        """Set value in cache with optional TTL."""
        if not self.is_initialized or not self.redis_client:
            logger.warning("Cache not initialized")
            return False
        
        try:
            # Serialize data
            try:
                # Try JSON first (for simple data)
                serialized_data = json.dumps(value, default=str)
            except (TypeError, ValueError):
                # Fall back to pickle (for complex objects)
                serialized_data = pickle.dumps(value)
            
            # Set TTL
            if ttl is None:
                ttl = self.DEFAULT_TTL
            
            # Store in Redis
            result = await self.redis_client.setex(key, ttl, serialized_data)
            
            return result is True
            
        except Exception as e:
            logger.error(f"Error setting key {key} in cache: {e}")
            return False
    
    async def delete(self, key: str) -> bool:
        """Delete key from cache."""
        if not self.is_initialized or not self.redis_client:
            logger.warning("Cache not initialized")
            return False
        
        try:
            result = await self.redis_client.delete(key)
            return result > 0
            
        except Exception as e:
            logger.error(f"Error deleting key {key} from cache: {e}")
            return False
    
    async def exists(self, key: str) -> bool:
        """Check if key exists in cache."""
        if not self.is_initialized or not self.redis_client:
            logger.warning("Cache not initialized")
            return False
        
        try:
            result = await self.redis_client.exists(key)
            return result > 0
            
        except Exception as e:
            logger.error(f"Error checking if key {key} exists in cache: {e}")
            return False
    
    async def get_recommendations(self, user_id: str, strategy: str, 
                                 num_recommendations: int) -> Optional[List[Dict]]:
        """Get cached recommendations for a user."""
        cache_key = f"{self.RECOMMENDATION_PREFIX}{user_id}:{strategy}:{num_recommendations}"
        
        cached_data = await self.get(cache_key)
        
        if cached_data:
            logger.debug(f"Cache hit for recommendations: {cache_key}")
            return cached_data.get("recommendations")
        
        return None
    
    async def set_recommendations(self, user_id: str, strategy: str, 
                                num_recommendations: int, recommendations: List[Dict],
                                ttl: Optional[int] = None) -> bool:
        """Cache recommendations for a user."""
        cache_key = f"{self.RECOMMENDATION_PREFIX}{user_id}:{strategy}:{num_recommendations}"
        
        cache_data = {
            "recommendations": recommendations,
            "user_id": user_id,
            "strategy": strategy,
            "num_recommendations": num_recommendations,
            "timestamp": datetime.now().isoformat()
        }
        
        if ttl is None:
            ttl = self.DEFAULT_TTL
        
        success = await self.set(cache_key, cache_data, ttl)
        
        if success:
            logger.debug(f"Cached recommendations: {cache_key}")
        
        return success
    
    async def get_user_profile(self, user_id: str) -> Optional[Dict]:
        """Get cached user profile."""
        cache_key = f"{self.USER_PROFILE_PREFIX}{user_id}"
        return await self.get(cache_key)
    
    async def set_user_profile(self, user_id: str, profile: Dict, 
                               ttl: Optional[int] = None) -> bool:
        """Cache user profile."""
        cache_key = f"{self.USER_PROFILE_PREFIX}{user_id}"
        
        if ttl is None:
            ttl = self.USER_PROFILE_TTL
        
        return await self.set(cache_key, profile, ttl)
    
    async def get_similar_products(self, product_id: str, 
                                 num_similar: int) -> Optional[List[Dict]]:
        """Get cached similar products."""
        cache_key = f"{self.SIMILAR_PRODUCTS_PREFIX}{product_id}:{num_similar}"
        
        cached_data = await self.get(cache_key)
        
        if cached_data:
            logger.debug(f"Cache hit for similar products: {cache_key}")
            return cached_data.get("similar_products")
        
        return None
    
    async def set_similar_products(self, product_id: str, num_similar: int,
                                  similar_products: List[Dict],
                                  ttl: Optional[int] = None) -> bool:
        """Cache similar products."""
        cache_key = f"{self.SIMILAR_PRODUCTS_PREFIX}{product_id}:{num_similar}"
        
        cache_data = {
            "similar_products": similar_products,
            "product_id": product_id,
            "num_similar": num_similar,
            "timestamp": datetime.now().isoformat()
        }
        
        if ttl is None:
            ttl = self.SIMILAR_PRODUCTS_TTL
        
        success = await self.set(cache_key, cache_data, ttl)
        
        if success:
            logger.debug(f"Cached similar products: {cache_key}")
        
        return success
    
    async def invalidate_user_cache(self, user_id: str) -> int:
        """Invalidate all cache entries for a user."""
        if not self.is_initialized or not self.redis_client:
            logger.warning("Cache not initialized")
            return 0
        
        try:
            # Find all keys for this user
            pattern = f"*{user_id}*"
            keys = await self.redis_client.keys(pattern)
            
            if not keys:
                return 0
            
            # Delete all found keys
            deleted_count = await self.redis_client.delete(*keys)
            
            logger.info(f"Invalidated {deleted_count} cache entries for user {user_id}")
            return deleted_count
            
        except Exception as e:
            logger.error(f"Error invalidating user cache for {user_id}: {e}")
            return 0
    
    async def invalidate_product_cache(self, product_id: str) -> int:
        """Invalidate all cache entries for a product."""
        if not self.is_initialized or not self.redis_client:
            logger.warning("Cache not initialized")
            return 0
        
        try:
            # Find all keys for this product
            pattern = f"*{product_id}*"
            keys = await self.redis_client.keys(pattern)
            
            if not keys:
                return 0
            
            # Delete all found keys
            deleted_count = await self.redis_client.delete(*keys)
            
            logger.info(f"Invalidated {deleted_count} cache entries for product {product_id}")
            return deleted_count
            
        except Exception as e:
            logger.error(f"Error invalidating product cache for {product_id}: {e}")
            return 0
    
    async def get_cache_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        if not self.is_initialized or not self.redis_client:
            logger.warning("Cache not initialized")
            return {}
        
        try:
            # Get Redis info
            info = await self.redis_client.info()
            
            # Get key counts by type
            recommendation_keys = await self.redis_client.keys(f"{self.RECOMMENDATION_PREFIX}*")
            user_profile_keys = await self.redis_client.keys(f"{self.USER_PROFILE_PREFIX}*")
            similar_products_keys = await self.redis_client.keys(f"{self.SIMILAR_PRODUCTS_PREFIX}*")
            
            return {
                "redis_memory_used": info.get("used_memory_human", "unknown"),
                "redis_connected_clients": info.get("connected_clients", 0),
                "redis_total_commands_processed": info.get("total_commands_processed", 0),
                "cache_keys": {
                    "recommendations": len(recommendation_keys),
                    "user_profiles": len(user_profile_keys),
                    "similar_products": len(similar_products_keys),
                    "total": len(recommendation_keys) + len(user_profile_keys) + len(similar_products_keys)
                },
                "redis_uptime_in_seconds": info.get("uptime_in_seconds", 0)
            }
            
        except Exception as e:
            logger.error(f"Error getting cache stats: {e}")
            return {}
    
    async def clear_all(self) -> bool:
        """Clear all cache entries."""
        if not self.is_initialized or not self.redis_client:
            logger.warning("Cache not initialized")
            return False
        
        try:
            await self.redis_client.flushdb()
            logger.info("Cleared all cache entries")
            return True
            
        except Exception as e:
            logger.error(f"Error clearing cache: {e}")
            return False
    
    async def cleanup(self) -> None:
        """Clean up cache resources."""
        logger.info("Cleaning up cache...")
        
        try:
            if self.redis_client:
                await self.redis_client.close()
                self.redis_client = None
            
            self.is_initialized = False
            logger.info("Cache cleaned up successfully")
            
        except Exception as e:
            logger.error(f"Error during cache cleanup: {e}")
    
    def is_healthy(self) -> bool:
        """Check if cache is healthy."""
        return self.is_initialized and self.redis_client is not None
    
    async def warm_cache(self, user_ids: List[str], product_ids: List[str]) -> None:
        """Warm up cache with frequently accessed data."""
        logger.info(f"Warming up cache for {len(user_ids)} users and {len(product_ids)} products")
        
        try:
            # This would typically pre-compute and cache recommendations
            # for active users and popular products
            
            # For demonstration, we'll just log the intent
            for user_id in user_ids[:10]:  # Limit to avoid overwhelming
                logger.debug(f"Pre-warming cache for user {user_id}")
            
            for product_id in product_ids[:10]:  # Limit to avoid overwhelming
                logger.debug(f"Pre-warming cache for product {product_id}")
            
            logger.info("Cache warm-up completed")
            
        except Exception as e:
            logger.error(f"Error during cache warm-up: {e}")
    
    async def get_ttl(self, key: str) -> int:
        """Get remaining TTL for a key."""
        if not self.is_initialized or not self.redis_client:
            logger.warning("Cache not initialized")
            return -1
        
        try:
            return await self.redis_client.ttl(key)
        except Exception as e:
            logger.error(f"Error getting TTL for key {key}: {e}")
            return -1
