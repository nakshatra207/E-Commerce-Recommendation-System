"""
Metrics collection and monitoring for the e-commerce recommendation system.
Tracks performance, accuracy, and system health metrics.
"""

import time
import logging
from typing import Dict, List, Optional, Any
from datetime import datetime, timedelta
from collections import defaultdict, deque
import asyncio
import json
from dataclasses import dataclass, asdict

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class RecommendationMetrics:
    """Metrics for recommendation requests."""
    user_id: str
    strategy: str
    num_recommendations: int
    response_time_ms: float
    timestamp: datetime
    cache_hit: bool = False


@dataclass
class InteractionMetrics:
    """Metrics for user interactions."""
    user_id: str
    product_id: str
    interaction_type: str
    timestamp: datetime
    rating: Optional[float] = None


@dataclass
class FeedbackMetrics:
    """Metrics for recommendation feedback."""
    user_id: str
    product_id: str
    recommendation_id: str
    feedback_type: str
    timestamp: datetime
    rating: Optional[float] = None


class MetricsCollector:
    """Collects and manages system metrics."""
    
    def __init__(self, max_history_size: int = 10000):
        self.max_history_size = max_history_size
        self.is_initialized = False
        
        # Metrics storage
        self.recommendation_metrics: deque = deque(maxlen=max_history_size)
        self.interaction_metrics: deque = deque(maxlen=max_history_size)
        self.feedback_metrics: deque = deque(maxlen=max_history_size)
        
        # Aggregated metrics
        self.total_requests = 0
        self.total_response_time = 0.0
        self.cache_hits = 0
        self.cache_misses = 0
        
        # Performance metrics
        self.response_times: deque = deque(maxlen=1000)
        self.hourly_stats: Dict[str, Dict] = defaultdict(dict)
        
        # System health
        self.start_time = datetime.now()
        self.last_health_check = datetime.now()
        
    async def initialize(self) -> None:
        """Initialize the metrics collector."""
        if self.is_initialized:
            logger.warning("Metrics collector already initialized")
            return
            
        logger.info("Initializing metrics collector...")
        self.is_initialized = True
        self.start_time = datetime.now()
        logger.info("Metrics collector initialized successfully")
    
    async def record_recommendation_request(
        self, 
        user_id: str, 
        strategy: str, 
        num_recommendations: int, 
        response_time: float,
        cache_hit: bool = False
    ) -> None:
        """Record a recommendation request."""
        try:
            metric = RecommendationMetrics(
                user_id=user_id,
                strategy=strategy,
                num_recommendations=num_recommendations,
                response_time_ms=response_time,
                timestamp=datetime.now(),
                cache_hit=cache_hit
            )
            
            self.recommendation_metrics.append(metric)
            self.total_requests += 1
            self.total_response_time += response_time
            self.response_times.append(response_time)
            
            if cache_hit:
                self.cache_hits += 1
            else:
                self.cache_misses += 1
            
            # Update hourly stats
            await self._update_hourly_stats(metric)
            
            logger.debug(f"Recorded recommendation request for user {user_id}")
            
        except Exception as e:
            logger.error(f"Error recording recommendation request: {e}")
    
    async def record_interaction(self, interaction: Any) -> None:
        """Record a user interaction."""
        try:
            metric = InteractionMetrics(
                user_id=interaction.user_id,
                product_id=interaction.product_id,
                interaction_type=interaction.interaction_type,
                timestamp=interaction.timestamp or datetime.now(),
                rating=interaction.rating
            )
            
            self.interaction_metrics.append(metric)
            logger.debug(f"Recorded interaction: {interaction.interaction_type} for user {interaction.user_id}")
            
        except Exception as e:
            logger.error(f"Error recording interaction: {e}")
    
    async def record_feedback(self, feedback: Any) -> None:
        """Record recommendation feedback."""
        try:
            metric = FeedbackMetrics(
                user_id=feedback.user_id,
                product_id=feedback.product_id,
                recommendation_id=feedback.recommendation_id,
                feedback_type=feedback.feedback_type,
                timestamp=feedback.timestamp or datetime.now(),
                rating=feedback.rating
            )
            
            self.feedback_metrics.append(metric)
            logger.debug(f"Recorded feedback: {feedback.feedback_type} for user {feedback.user_id}")
            
        except Exception as e:
            logger.error(f"Error recording feedback: {e}")
    
    async def record_cache_hit(self) -> None:
        """Record a cache hit."""
        self.cache_hits += 1
    
    async def record_similar_products_request(self, product_id: str, num_similar: int) -> None:
        """Record a similar products request."""
        try:
            # Similar products requests are a type of recommendation request
            await self.record_recommendation_request(
                user_id="similar_products",
                strategy="content_based",
                num_recommendations=num_similar,
                response_time=0.0  # Would be measured in the actual implementation
            )
            
        except Exception as e:
            logger.error(f"Error recording similar products request: {e}")
    
    async def get_metrics(self) -> Dict[str, Any]:
        """Get comprehensive system metrics."""
        try:
            current_time = datetime.now()
            uptime = current_time - self.start_time
            
            # Basic metrics
            avg_response_time = self.total_response_time / max(self.total_requests, 1)
            cache_hit_rate = self.cache_hits / max(self.cache_hits + self.cache_misses, 1)
            
            # Response time statistics
            if self.response_times:
                response_times_list = list(self.response_times)
                response_times_list.sort()
                n = len(response_times_list)
                
                p50 = response_times_list[n // 2] if n > 0 else 0
                p95 = response_times_list[int(n * 0.95)] if n > 0 else 0
                p99 = response_times_list[int(n * 0.99)] if n > 0 else 0
            else:
                p50 = p95 = p99 = 0
            
            # Strategy performance
            strategy_stats = self._calculate_strategy_stats()
            
            # Recent activity (last hour)
            recent_activity = self._get_recent_activity()
            
            # System health
            system_health = self._calculate_system_health()
            
            return {
                "basic_metrics": {
                    "total_requests": self.total_requests,
                    "avg_response_time": avg_response_time,
                    "cache_hit_rate": cache_hit_rate,
                    "uptime_seconds": uptime.total_seconds()
                },
                "response_time_stats": {
                    "p50": p50,
                    "p95": p95,
                    "p99": p99
                },
                "strategy_performance": strategy_stats,
                "recent_activity": recent_activity,
                "system_health": system_health,
                "timestamp": current_time.isoformat()
            }
            
        except Exception as e:
            logger.error(f"Error getting metrics: {e}")
            return {"error": str(e)}
    
    async def _update_hourly_stats(self, metric: RecommendationMetrics) -> None:
        """Update hourly statistics."""
        try:
            hour_key = metric.timestamp.strftime("%Y-%m-%d-%H")
            
            if hour_key not in self.hourly_stats:
                self.hourly_stats[hour_key] = {
                    "requests": 0,
                    "total_response_time": 0.0,
                    "cache_hits": 0,
                    "strategies": defaultdict(int)
                }
            
            stats = self.hourly_stats[hour_key]
            stats["requests"] += 1
            stats["total_response_time"] += metric.response_time_ms
            stats["strategies"][metric.strategy] += 1
            
            if metric.cache_hit:
                stats["cache_hits"] += 1
            
        except Exception as e:
            logger.error(f"Error updating hourly stats: {e}")
    
    def _calculate_strategy_stats(self) -> Dict[str, Dict]:
        """Calculate performance statistics by strategy."""
        strategy_stats = defaultdict(lambda: {
            "requests": 0,
            "total_response_time": 0.0,
            "avg_response_time": 0.0
        })
        
        for metric in self.recommendation_metrics:
            stats = strategy_stats[metric.strategy]
            stats["requests"] += 1
            stats["total_response_time"] += metric.response_time_ms
        
        # Calculate averages
        for strategy, stats in strategy_stats.items():
            if stats["requests"] > 0:
                stats["avg_response_time"] = stats["total_response_time"] / stats["requests"]
        
        return dict(strategy_stats)
    
    def _get_recent_activity(self, last_minutes: int = 60) -> Dict[str, Any]:
        """Get activity statistics for the last N minutes."""
        try:
            cutoff_time = datetime.now() - timedelta(minutes=last_minutes)
            
            recent_recommendations = [
                m for m in self.recommendation_metrics 
                if m.timestamp >= cutoff_time
            ]
            
            recent_interactions = [
                m for m in self.interaction_metrics 
                if m.timestamp >= cutoff_time
            ]
            
            recent_feedback = [
                m for m in self.feedback_metrics 
                if m.timestamp >= cutoff_time
            ]
            
            return {
                "recommendation_requests": len(recent_recommendations),
                "user_interactions": len(recent_interactions),
                "feedback_received": len(recent_feedback),
                "unique_users": len(set(m.user_id for m in recent_recommendations)),
                "unique_products": len(set(m.product_id for m in recent_interactions))
            }
            
        except Exception as e:
            logger.error(f"Error getting recent activity: {e}")
            return {}
    
    def _calculate_system_health(self) -> str:
        """Calculate overall system health status."""
        try:
            # Check if we're receiving requests
            time_since_last_request = None
            if self.recommendation_metrics:
                last_request = max(m.timestamp for m in self.recommendation_metrics)
                time_since_last_request = datetime.now() - last_request
            
            # Check response times
            avg_response_time = self.total_response_time / max(self.total_requests, 1)
            
            # Determine health status
            if (time_since_last_request and time_since_last_request > timedelta(minutes=5)):
                return "no_activity"
            elif avg_response_time > 5000:  # 5 seconds
                return "slow"
            elif self.cache_hits + self.cache_misses == 0:
                return "starting"
            else:
                return "healthy"
                
        except Exception as e:
            logger.error(f"Error calculating system health: {e}")
            return "unknown"
    
    async def cleanup(self) -> None:
        """Clean up metrics collector resources."""
        logger.info("Cleaning up metrics collector...")
        
        # Save final metrics if needed
        try:
            final_metrics = await self.get_metrics()
            logger.info(f"Final metrics: {final_metrics}")
        except Exception as e:
            logger.error(f"Error saving final metrics: {e}")
        
        # Clear metrics
        self.recommendation_metrics.clear()
        self.interaction_metrics.clear()
        self.feedback_metrics.clear()
        
        self.is_initialized = False
        logger.info("Metrics collector cleaned up successfully")
    
    def is_healthy(self) -> bool:
        """Check if metrics collector is healthy."""
        return self.is_initialized
    
    async def export_metrics(self, filepath: str) -> None:
        """Export metrics to a file."""
        try:
            metrics_data = await self.get_metrics()
            
            with open(filepath, 'w') as f:
                json.dump(metrics_data, f, indent=2, default=str)
            
            logger.info(f"Metrics exported to {filepath}")
            
        except Exception as e:
            logger.error(f"Error exporting metrics: {e}")
            raise
    
    def get_top_users(self, limit: int = 10) -> List[Dict]:
        """Get top users by number of requests."""
        try:
            user_counts = defaultdict(int)
            
            for metric in self.recommendation_metrics:
                user_counts[metric.user_id] += 1
            
            top_users = sorted(user_counts.items(), key=lambda x: x[1], reverse=True)[:limit]
            
            return [
                {"user_id": user_id, "request_count": count}
                for user_id, count in top_users
            ]
            
        except Exception as e:
            logger.error(f"Error getting top users: {e}")
            return []
    
    def get_popular_strategies(self) -> Dict[str, int]:
        """Get usage statistics for different recommendation strategies."""
        try:
            strategy_counts = defaultdict(int)
            
            for metric in self.recommendation_metrics:
                strategy_counts[metric.strategy] += 1
            
            return dict(strategy_counts)
            
        except Exception as e:
            logger.error(f"Error getting popular strategies: {e}")
            return {}
