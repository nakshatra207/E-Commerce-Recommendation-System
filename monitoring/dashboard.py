"""
Monitoring dashboard for the e-commerce recommendation system.
Provides real-time metrics, system health, and performance visualization.
"""

import json
import logging
import asyncio
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
import uvicorn

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class RecommendationDashboard:
    """Monitoring dashboard for recommendation system metrics."""
    
    def __init__(self):
        self.app = FastAPI(title="Recommendation System Dashboard")
        self.templates = Jinja2Templates(directory="monitoring/templates")
        self.metrics_data = {}
        self.setup_routes()
    
    def setup_routes(self):
        """Setup dashboard routes."""
        
        @self.app.get("/", response_class=HTMLResponse)
        async def dashboard(request: Request):
            """Main dashboard page."""
            return self.templates.TemplateResponse("dashboard.html", {
                "request": request,
                "title": "Recommendation System Dashboard"
            })
        
        @self.app.get("/api/metrics")
        async def get_metrics():
            """Get current metrics data."""
            return await self.get_current_metrics()
        
        @self.app.get("/api/performance")
        async def get_performance():
            """Get performance metrics."""
            return await self.get_performance_metrics()
        
        @self.app.get("/api/health")
        async def get_health():
            """Get system health status."""
            return await self.get_system_health()
        
        @self.app.get("/api/recommendations/stats")
        async def get_recommendation_stats():
            """Get recommendation statistics."""
            return await self.get_recommendation_statistics()
    
    async def get_current_metrics(self) -> Dict[str, Any]:
        """Get current system metrics."""
        try:
            # This would typically fetch from your metrics collector
            current_time = datetime.now()
            
            # Sample metrics data
            metrics = {
                "timestamp": current_time.isoformat(),
                "total_requests": 15420,
                "requests_per_second": 12.5,
                "avg_response_time": 245.8,
                "cache_hit_rate": 0.73,
                "active_users": 342,
                "recommendations_generated": 12890,
                "error_rate": 0.02,
                "cpu_usage": 45.2,
                "memory_usage": 68.7,
                "disk_usage": 34.1
            }
            
            return metrics
            
        except Exception as e:
            logger.error(f"Error getting current metrics: {e}")
            return {"error": str(e)}
    
    async def get_performance_metrics(self) -> Dict[str, Any]:
        """Get detailed performance metrics."""
        try:
            # Sample performance data over time
            time_series_data = self._generate_time_series_data()
            
            performance_metrics = {
                "response_time_history": time_series_data["response_times"],
                "throughput_history": time_series_data["throughput"],
                "cache_performance": time_series_data["cache_performance"],
                "strategy_performance": {
                    "collaborative": {"avg_response_time": 234.5, "accuracy": 0.78},
                    "content_based": {"avg_response_time": 189.2, "accuracy": 0.72},
                    "hybrid": {"avg_response_time": 267.8, "accuracy": 0.85}
                }
            }
            
            return performance_metrics
            
        except Exception as e:
            logger.error(f"Error getting performance metrics: {e}")
            return {"error": str(e)}
    
    async def get_system_health(self) -> Dict[str, Any]:
        """Get system health status."""
        try:
            health_status = {
                "overall_status": "healthy",
                "services": {
                    "spark": {"status": "healthy", "uptime": "2d 14h 32m", "last_check": datetime.now().isoformat()},
                    "kafka": {"status": "healthy", "uptime": "5d 8h 15m", "last_check": datetime.now().isoformat()},
                    "redis": {"status": "healthy", "uptime": "1d 3h 45m", "last_check": datetime.now().isoformat()},
                    "api": {"status": "healthy", "uptime": "0d 12h 20m", "last_check": datetime.now().isoformat()}
                },
                "alerts": [
                    {
                        "level": "warning",
                        "message": "High memory usage on Spark executor 3",
                        "timestamp": (datetime.now() - timedelta(minutes=15)).isoformat()
                    }
                ],
                "resource_usage": {
                    "cpu": {"current": 45.2, "threshold": 80.0, "status": "normal"},
                    "memory": {"current": 68.7, "threshold": 85.0, "status": "normal"},
                    "disk": {"current": 34.1, "threshold": 90.0, "status": "normal"}
                }
            }
            
            return health_status
            
        except Exception as e:
            logger.error(f"Error getting system health: {e}")
            return {"error": str(e)}
    
    async def get_recommendation_statistics(self) -> Dict[str, Any]:
        """Get recommendation-specific statistics."""
        try:
            stats = {
                "total_recommendations": 12890,
                "unique_users_recommended": 342,
                "popular_categories": [
                    {"category": "electronics", "count": 3421},
                    {"category": "books", "count": 2890},
                    {"category": "clothing", "count": 2341},
                    {"category": "home", "count": 1876},
                    {"category": "sports", "count": 1562}
                ],
                "strategy_distribution": {
                    "collaborative": 0.45,
                    "content_based": 0.25,
                    "hybrid": 0.30
                },
                "accuracy_metrics": {
                    "precision_at_10": 0.78,
                    "recall_at_10": 0.65,
                    "ndcg_at_10": 0.82,
                    "diversity_score": 0.73,
                    "coverage": 0.89
                },
                "user_engagement": {
                    "click_through_rate": 0.23,
                    "conversion_rate": 0.08,
                    "avg_session_duration": 456.7,
                    "bounce_rate": 0.34
                }
            }
            
            return stats
            
        except Exception as e:
            logger.error(f"Error getting recommendation statistics: {e}")
            return {"error": str(e)}
    
    def _generate_time_series_data(self) -> Dict[str, List]:
        """Generate sample time series data for charts."""
        now = datetime.now()
        time_points = []
        response_times = []
        throughput = []
        cache_performance = []
        
        for i in range(24):  # Last 24 hours
            timestamp = now - timedelta(hours=i)
            time_points.append(timestamp.isoformat())
            
            # Generate realistic-looking data
            response_times.append(200 + (i % 6) * 50 + (i % 3) * 25)
            throughput.append(10 + (i % 8) * 3 + (i % 4) * 2)
            cache_performance.append(0.65 + (i % 10) * 0.03)
        
        return {
            "timestamps": time_points,
            "response_times": response_times,
            "throughput": throughput,
            "cache_performance": cache_performance
        }
    
    def create_response_time_chart(self) -> go.Figure:
        """Create response time chart."""
        data = self._generate_time_series_data()
        
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=data["timestamps"],
            y=data["response_times"],
            mode='lines+markers',
            name='Response Time (ms)',
            line=dict(color='#3B82F6', width=2),
            marker=dict(size=4)
        ))
        
        fig.update_layout(
            title="Response Time Over Last 24 Hours",
            xaxis_title="Time",
            yaxis_title="Response Time (ms)",
            template="plotly_white",
            height=400
        )
        
        return fig
    
    def create_throughput_chart(self) -> go.Figure:
        """Create throughput chart."""
        data = self._generate_time_series_data()
        
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=data["timestamps"],
            y=data["throughput"],
            mode='lines+markers',
            name='Requests per Second',
            line=dict(color='#10B981', width=2),
            marker=dict(size=4)
        ))
        
        fig.update_layout(
            title="System Throughput Over Last 24 Hours",
            xaxis_title="Time",
            yaxis_title="Requests per Second",
            template="plotly_white",
            height=400
        )
        
        return fig
    
    def create_strategy_performance_chart(self) -> go.Figure:
        """Create strategy performance comparison chart."""
        strategies = ['Collaborative', 'Content-Based', 'Hybrid']
        response_times = [234.5, 189.2, 267.8]
        accuracies = [0.78, 0.72, 0.85]
        
        fig = make_subplots(
            rows=1, cols=2,
            subplot_titles=('Average Response Time (ms)', 'Accuracy Score'),
            specs=[[{"secondary_y": False}, {"secondary_y": False}]]
        )
        
        # Response time bars
        fig.add_trace(
            go.Bar(x=strategies, y=response_times, name='Response Time', marker_color='#3B82F6'),
            row=1, col=1
        )
        
        # Accuracy bars
        fig.add_trace(
            go.Bar(x=strategies, y=accuracies, name='Accuracy', marker_color='#10B981'),
            row=1, col=2
        )
        
        fig.update_layout(
            title="Strategy Performance Comparison",
            template="plotly_white",
            height=400,
            showlegend=False
        )
        
        return fig
    
    def create_category_distribution_chart(self) -> go.Figure:
        """Create category distribution pie chart."""
        categories = ['Electronics', 'Books', 'Clothing', 'Home', 'Sports']
        counts = [3421, 2890, 2341, 1876, 1562]
        
        fig = go.Figure(data=[go.Pie(
            labels=categories,
            values=counts,
            hole=0.3,
            marker_colors=['#3B82F6', '#10B981', '#F59E0B', '#EF4444', '#8B5CF6']
        )])
        
        fig.update_layout(
            title="Recommendations by Category",
            template="plotly_white",
            height=400
        )
        
        return fig


# HTML Template for Dashboard
DASHBOARD_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{{ title }}</title>
    <script src="https://cdn.plot.ly/plotly-latest.min.js"></script>
    <script src="https://cdn.tailwindcss.com"></script>
    <style>
        .metric-card {
            @apply bg-white rounded-lg shadow-md p-6 border border-gray-200;
        }
        .metric-value {
            @apply text-3xl font-bold text-blue-600;
        }
        .metric-label {
            @apply text-gray-600 text-sm mt-2;
        }
        .status-healthy { @apply text-green-600; }
        .status-warning { @apply text-yellow-600; }
        .status-error { @apply text-red-600; }
    </style>
</head>
<body class="bg-gray-100">
    <div class="container mx-auto px-4 py-8">
        <header class="mb-8">
            <h1 class="text-4xl font-bold text-gray-800">{{ title }}</h1>
            <p class="text-gray-600 mt-2">Real-time monitoring and analytics</p>
        </header>

        <!-- Key Metrics -->
        <section class="mb-8">
            <h2 class="text-2xl font-semibold text-gray-800 mb-4">Key Metrics</h2>
            <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-6" id="keyMetrics">
                <!-- Metrics will be populated by JavaScript -->
            </div>
        </section>

        <!-- Charts -->
        <section class="mb-8">
            <h2 class="text-2xl font-semibold text-gray-800 mb-4">Performance Charts</h2>
            <div class="grid grid-cols-1 lg:grid-cols-2 gap-6">
                <div class="bg-white rounded-lg shadow-md p-6">
                    <div id="responseTimeChart"></div>
                </div>
                <div class="bg-white rounded-lg shadow-md p-6">
                    <div id="throughputChart"></div>
                </div>
                <div class="bg-white rounded-lg shadow-md p-6">
                    <div id="strategyPerformanceChart"></div>
                </div>
                <div class="bg-white rounded-lg shadow-md p-6">
                    <div id="categoryDistributionChart"></div>
                </div>
            </div>
        </section>

        <!-- System Health -->
        <section class="mb-8">
            <h2 class="text-2xl font-semibold text-gray-800 mb-4">System Health</h2>
            <div class="bg-white rounded-lg shadow-md p-6">
                <div id="systemHealth">
                    <!-- Health status will be populated by JavaScript -->
                </div>
            </div>
        </section>

        <!-- Recommendation Statistics -->
        <section class="mb-8">
            <h2 class="text-2xl font-semibold text-gray-800 mb-4">Recommendation Statistics</h2>
            <div class="grid grid-cols-1 lg:grid-cols-2 gap-6">
                <div class="bg-white rounded-lg shadow-md p-6">
                    <h3 class="text-lg font-semibold mb-4">Accuracy Metrics</h3>
                    <div id="accuracyMetrics">
                        <!-- Accuracy metrics will be populated by JavaScript -->
                    </div>
                </div>
                <div class="bg-white rounded-lg shadow-md p-6">
                    <h3 class="text-lg font-semibold mb-4">User Engagement</h3>
                    <div id="userEngagement">
                        <!-- Engagement metrics will be populated by JavaScript -->
                    </div>
                </div>
            </div>
        </section>
    </div>

    <script>
        // Auto-refresh every 30 seconds
        let refreshInterval = setInterval(updateDashboard, 30000);

        async function updateDashboard() {
            try {
                // Update key metrics
                const metrics = await fetch('/api/metrics').then(r => r.json());
                updateKeyMetrics(metrics);

                // Update system health
                const health = await fetch('/api/health').then(r => r.json());
                updateSystemHealth(health);

                // Update recommendation stats
                const stats = await fetch('/api/recommendations/stats').then(r => r.json());
                updateRecommendationStats(stats);

                // Update charts
                updateCharts();

            } catch (error) {
                console.error('Error updating dashboard:', error);
            }
        }

        function updateKeyMetrics(metrics) {
            const container = document.getElementById('keyMetrics');
            container.innerHTML = `
                <div class="metric-card">
                    <div class="metric-value">${metrics.total_requests?.toLocaleString() || 'N/A'}</div>
                    <div class="metric-label">Total Requests</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">${metrics.requests_per_second?.toFixed(1) || 'N/A'}</div>
                    <div class="metric-label">Requests/Second</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">${metrics.avg_response_time?.toFixed(1) || 'N/A'}ms</div>
                    <div class="metric-label">Avg Response Time</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">${(metrics.cache_hit_rate * 100)?.toFixed(1) || 'N/A'}%</div>
                    <div class="metric-label">Cache Hit Rate</div>
                </div>
            `;
        }

        function updateSystemHealth(health) {
            const container = document.getElementById('systemHealth');
            let servicesHtml = '';
            
            for (const [service, info] of Object.entries(health.services || {})) {
                const statusClass = info.status === 'healthy' ? 'status-healthy' : 
                                   info.status === 'warning' ? 'status-warning' : 'status-error';
                servicesHtml += `
                    <div class="flex justify-between items-center py-2 border-b">
                        <span class="font-medium">${service.charAt(0).toUpperCase() + service.slice(1)}</span>
                        <span class="${statusClass}">${info.status}</span>
                    </div>
                `;
            }

            container.innerHTML = `
                <div class="grid grid-cols-1 md:grid-cols-2 gap-4">
                    <div>
                        <h3 class="font-semibold mb-2">Service Status</h3>
                        ${servicesHtml}
                    </div>
                    <div>
                        <h3 class="font-semibold mb-2">Resource Usage</h3>
                        ${Object.entries(health.resource_usage || {}).map(([resource, info]) => `
                            <div class="mb-2">
                                <div class="flex justify-between">
                                    <span>${resource.charAt(0).toUpperCase() + resource.slice(1)}</span>
                                    <span>${info.current.toFixed(1)}%</span>
                                </div>
                                <div class="w-full bg-gray-200 rounded-full h-2">
                                    <div class="bg-blue-600 h-2 rounded-full" style="width: ${info.current}%"></div>
                                </div>
                            </div>
                        `).join('')}
                    </div>
                </div>
            `;
        }

        function updateRecommendationStats(stats) {
            // Update accuracy metrics
            const accuracyContainer = document.getElementById('accuracyMetrics');
            accuracyContainer.innerHTML = Object.entries(stats.accuracy_metrics || {}).map(([metric, value]) => `
                <div class="flex justify-between py-1">
                    <span>${metric.replace(/_/g, ' ').charAt(0).toUpperCase() + metric.slice(1)}</span>
                    <span class="font-medium">${typeof value === 'number' ? value.toFixed(3) : value}</span>
                </div>
            `).join('');

            // Update user engagement
            const engagementContainer = document.getElementById('userEngagement');
            engagementContainer.innerHTML = Object.entries(stats.user_engagement || {}).map(([metric, value]) => `
                <div class="flex justify-between py-1">
                    <span>${metric.replace(/_/g, ' ').charAt(0).toUpperCase() + metric.slice(1)}</span>
                    <span class="font-medium">${typeof value === 'number' ? value.toFixed(3) : value}</span>
                </div>
            `).join('');
        }

        function updateCharts() {
            // This would typically fetch real chart data
            // For now, we'll create sample charts
            createSampleCharts();
        }

        function createSampleCharts() {
            // Response Time Chart
            const responseTimeData = {
                x: ['00:00', '04:00', '08:00', '12:00', '16:00', '20:00'],
                y: [220, 180, 250, 320, 280, 240],
                type: 'scatter',
                mode: 'lines+markers',
                name: 'Response Time (ms)',
                line: {color: '#3B82F6'}
            };
            Plotly.newPlot('responseTimeChart', [responseTimeData], {
                title: 'Response Time Over Time',
                template: 'plotly_white'
            });

            // Throughput Chart
            const throughputData = {
                x: ['00:00', '04:00', '08:00', '12:00', '16:00', '20:00'],
                y: [8, 6, 12, 18, 15, 10],
                type: 'scatter',
                mode: 'lines+markers',
                name: 'Requests/Second',
                line: {color: '#10B981'}
            };
            Plotly.newPlot('throughputChart', [throughputData], {
                title: 'System Throughput',
                template: 'plotly_white'
            });

            // Strategy Performance Chart
            const strategyData = [{
                x: ['Collaborative', 'Content-Based', 'Hybrid'],
                y: [0.78, 0.72, 0.85],
                type: 'bar',
                marker: {color: '#3B82F6'}
            }];
            Plotly.newPlot('strategyPerformanceChart', strategyData, {
                title: 'Strategy Accuracy Comparison',
                template: 'plotly_white'
            });

            // Category Distribution Chart
            const categoryData = [{
                labels: ['Electronics', 'Books', 'Clothing', 'Home', 'Sports'],
                values: [3421, 2890, 2341, 1876, 1562],
                type: 'pie',
                hole: 0.3
            }];
            Plotly.newPlot('categoryDistributionChart', categoryData, {
                title: 'Recommendations by Category',
                template: 'plotly_white'
            });
        }

        // Initialize dashboard on page load
        document.addEventListener('DOMContentLoaded', updateDashboard);
    </script>
</body>
</html>
"""


def create_dashboard_app() -> FastAPI:
    """Create and configure the dashboard application."""
    dashboard = RecommendationDashboard()
    
    # Create templates directory and file
    import os
    os.makedirs("monitoring/templates", exist_ok=True)
    
    with open("monitoring/templates/dashboard.html", "w") as f:
        f.write(DASHBOARD_TEMPLATE)
    
    return dashboard.app


if __name__ == "__main__":
    # Run the dashboard
    app = create_dashboard_app()
    uvicorn.run(app, host="0.0.0.0", port=8080, log_level="info")
