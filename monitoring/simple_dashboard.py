"""
Enhanced monitoring dashboard for the e-commerce recommendation system.
Provides comprehensive analytics and visualizations for the Amazon Sales dataset.
"""

import json
import time
from collections import Counter
from datetime import datetime
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
import uvicorn
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Create FastAPI app for dashboard
dashboard_app = FastAPI(title="Recommendation System Dashboard")

# Enhanced HTML template for dashboard
DASHBOARD_HTML = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>E-Commerce Recommendation System Dashboard</title>
    <script src="https://cdn.tailwindcss.com"></script>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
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
        .chart-card {
            @apply bg-white rounded-lg shadow-md p-6;
        }
        .chart-title {
            @apply text-lg font-semibold mb-4 text-gray-700;
        }
        .nav-tab {
            @apply px-4 py-2 rounded-t-lg font-medium cursor-pointer border-b-2;
        }
        .nav-tab.active {
            @apply bg-white text-blue-600 border-blue-600;
        }
        .nav-tab:not(.active) {
            @apply bg-gray-200 text-gray-600 border-transparent;
        }
        .tab-content { display: none; }
        .tab-content.active { display: block; }
    </style>
</head>
<body class="bg-gray-100">
    <div class="container mx-auto px-4 py-8">
        <header class="mb-8">
            <h1 class="text-4xl font-bold text-gray-800">E-Commerce Recommendation System</h1>
            <p class="text-gray-600 mt-2">Amazon Sales Dataset - Analytics Dashboard</p>
            <div class="mt-4 text-sm text-gray-500">
                Last updated: <span id="lastUpdate">{{ timestamp }}</span>
            </div>
        </header>

        <!-- Key Metrics -->
        <section class="mb-8">
            <h2 class="text-2xl font-semibold text-gray-800 mb-4">Key Metrics</h2>
            <div class="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-4" id="keyMetrics">
                <div class="metric-card">
                    <div class="metric-value">{{ total_users }}</div>
                    <div class="metric-label">Total Users</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">{{ total_products }}</div>
                    <div class="metric-label">Total Products</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">{{ total_interactions }}</div>
                    <div class="metric-label">Total Interactions</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value text-green-600">{{ total_purchases }}</div>
                    <div class="metric-label">Total Purchases</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value text-yellow-600">{{ avg_price }}</div>
                    <div class="metric-label">Avg Price (INR)</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value text-purple-600">{{ total_revenue }}</div>
                    <div class="metric-label">Total Revenue (INR)</div>
                </div>
            </div>
        </section>

        <!-- Tab Navigation -->
        <div class="flex gap-1 mb-0">
            <div class="nav-tab active" onclick="switchTab('overview')">Overview</div>
            <div class="nav-tab" onclick="switchTab('products')">Products</div>
            <div class="nav-tab" onclick="switchTab('users')">Users</div>
            <div class="nav-tab" onclick="switchTab('revenue')">Revenue</div>
        </div>

        <!-- OVERVIEW TAB -->
        <div id="tab-overview" class="tab-content active bg-white rounded-b-lg rounded-tr-lg shadow-md p-6">
            <div class="grid grid-cols-1 lg:grid-cols-2 gap-6">
                <div class="chart-card">
                    <h3 class="chart-title">Product Categories Distribution</h3>
                    <canvas id="categoryChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Interaction Types Breakdown</h3>
                    <canvas id="interactionChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Daily Interaction Trend</h3>
                    <canvas id="dailyTrendChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Price Category Distribution</h3>
                    <canvas id="priceCategoryChart"></canvas>
                </div>
            </div>
        </div>

        <!-- PRODUCTS TAB -->
        <div id="tab-products" class="tab-content bg-white rounded-b-lg rounded-tr-lg shadow-md p-6">
            <div class="grid grid-cols-1 lg:grid-cols-2 gap-6">
                <div class="chart-card">
                    <h3 class="chart-title">Top 10 Products by Interactions</h3>
                    <canvas id="topProductsChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Category vs Avg Price</h3>
                    <canvas id="categoryPriceChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Product Price Distribution</h3>
                    <canvas id="priceDistChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Brand Market Share</h3>
                    <canvas id="brandChart"></canvas>
                </div>
            </div>
        </div>

        <!-- USERS TAB -->
        <div id="tab-users" class="tab-content bg-white rounded-b-lg rounded-tr-lg shadow-md p-6">
            <div class="grid grid-cols-1 lg:grid-cols-2 gap-6">
                <div class="chart-card">
                    <h3 class="chart-title">Top 10 Most Active Users</h3>
                    <canvas id="topUsersChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">User Activity Distribution</h3>
                    <canvas id="userActivityDistChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Hourly Activity Pattern</h3>
                    <canvas id="hourlyChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Weekday vs Weekend Activity</h3>
                    <canvas id="weekendChart"></canvas>
                </div>
            </div>
        </div>

        <!-- REVENUE TAB -->
        <div id="tab-revenue" class="tab-content bg-white rounded-b-lg rounded-tr-lg shadow-md p-6">
            <div class="grid grid-cols-1 lg:grid-cols-2 gap-6">
                <div class="chart-card">
                    <h3 class="chart-title">Revenue by Category</h3>
                    <canvas id="categoryRevenueChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Daily Revenue Trend</h3>
                    <canvas id="dailyRevenueChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Purchase Rate by Category</h3>
                    <canvas id="purchaseRateChart"></canvas>
                </div>
                <div class="chart-card">
                    <h3 class="chart-title">Rating Distribution</h3>
                    <canvas id="ratingDistChart"></canvas>
                </div>
            </div>
        </div>

        <!-- Service Health & Quick Actions -->
        <section class="mt-8 mb-8">
            <div class="grid grid-cols-1 lg:grid-cols-2 gap-6">
                <div>
                    <h2 class="text-2xl font-semibold text-gray-800 mb-4">Service Health</h2>
                    <div class="bg-white rounded-lg shadow-md p-6">
                        <div class="grid grid-cols-1 md:grid-cols-2 gap-4">
                            <div class="flex justify-between items-center py-2 border-b">
                                <span class="font-medium">API Server</span>
                                <span class="status-healthy">Running</span>
                            </div>
                            <div class="flex justify-between items-center py-2 border-b">
                                <span class="font-medium">Redis Cache</span>
                                <span class="status-healthy">Running</span>
                            </div>
                            <div class="flex justify-between items-center py-2 border-b">
                                <span class="font-medium">HDFS</span>
                                <span class="status-healthy">Running</span>
                            </div>
                            <div class="flex justify-between items-center py-2 border-b">
                                <span class="font-medium">Data Processing</span>
                                <span class="status-healthy">Completed</span>
                            </div>
                        </div>
                    </div>
                </div>
                <div>
                    <h2 class="text-2xl font-semibold text-gray-800 mb-4">Quick Actions</h2>
                    <div class="grid grid-cols-1 md:grid-cols-3 gap-4">
                        <a href="http://localhost:8000/docs" target="_blank"
                           class="bg-blue-500 text-white px-6 py-3 rounded-lg text-center hover:bg-blue-600">
                            API Documentation
                        </a>
                        <button onclick="refreshData()"
                           class="bg-green-500 text-white px-6 py-3 rounded-lg hover:bg-green-600">
                            Refresh Data
                        </button>
                        <a href="http://localhost:9870" target="_blank"
                           class="bg-purple-500 text-white px-6 py-3 rounded-lg text-center hover:bg-purple-600">
                            Hadoop Web UI
                        </a>
                    </div>
                </div>
            </div>
        </section>
    </div>

    <script>
        // ---- Data from backend ----
        const categoryData = {{ category_data | safe }};
        const interactionData = {{ interaction_data | safe }};
        const dailyTrendData = {{ daily_trend_data | safe }};
        const priceCategoryData = {{ price_category_data | safe }};
        const topProductsData = {{ top_products_data | safe }};
        const categoryPriceData = {{ category_price_data | safe }};
        const priceDistData = {{ price_dist_data | safe }};
        const brandData = {{ brand_data | safe }};
        const topUsersData = {{ top_users_data | safe }};
        const userActivityDistData = {{ user_activity_dist_data | safe }};
        const hourlyData = {{ hourly_data | safe }};
        const weekendData = {{ weekend_data | safe }};
        const categoryRevenueData = {{ category_revenue_data | safe }};
        const dailyRevenueData = {{ daily_revenue_data | safe }};
        const purchaseRateData = {{ purchase_rate_data | safe }};
        const ratingDistData = {{ rating_dist_data | safe }};

        const PALETTE = ['#3B82F6','#10B981','#F59E0B','#EF4444','#8B5CF6','#EC4899','#14B8A6','#F97316','#6366F1','#84CC16'];

        // ---- Tab switching ----
        function switchTab(tab) {
            document.querySelectorAll('.tab-content').forEach(el => el.classList.remove('active'));
            document.querySelectorAll('.nav-tab').forEach(el => el.classList.remove('active'));
            document.getElementById('tab-' + tab).classList.add('active');
            event.target.classList.add('active');
        }

        // ---- Chart 1: Category Doughnut ----
        new Chart(document.getElementById('categoryChart').getContext('2d'), {
            type: 'doughnut',
            data: {
                labels: Object.keys(categoryData),
                datasets: [{ data: Object.values(categoryData), backgroundColor: PALETTE }]
            },
            options: { responsive: true, plugins: { legend: { position: 'bottom' } } }
        });

        // ---- Chart 2: Interaction Types Bar ----
        new Chart(document.getElementById('interactionChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: Object.keys(interactionData),
                datasets: [{ label: 'Count', data: Object.values(interactionData), backgroundColor: PALETTE }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true } } }
        });

        // ---- Chart 3: Daily Trend Line ----
        new Chart(document.getElementById('dailyTrendChart').getContext('2d'), {
            type: 'line',
            data: {
                labels: Object.keys(dailyTrendData),
                datasets: [{
                    label: 'Interactions', data: Object.values(dailyTrendData),
                    borderColor: '#3B82F6', backgroundColor: 'rgba(59,130,246,0.1)',
                    fill: true, tension: 0.3, pointRadius: 2
                }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true }, x: { ticks: { maxTicksLimit: 15 } } } }
        });

        // ---- Chart 4: Price Category Pie ----
        new Chart(document.getElementById('priceCategoryChart').getContext('2d'), {
            type: 'pie',
            data: {
                labels: Object.keys(priceCategoryData),
                datasets: [{ data: Object.values(priceCategoryData), backgroundColor: ['#10B981','#3B82F6','#F59E0B','#EF4444'] }]
            },
            options: { responsive: true, plugins: { legend: { position: 'bottom' } } }
        });

        // ---- Chart 5: Top Products Horizontal Bar ----
        new Chart(document.getElementById('topProductsChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: Object.keys(topProductsData),
                datasets: [{ label: 'Interactions', data: Object.values(topProductsData), backgroundColor: '#6366F1' }]
            },
            options: { indexAxis: 'y', responsive: true, plugins: { legend: { display: false } } }
        });

        // ---- Chart 6: Category vs Avg Price ----
        new Chart(document.getElementById('categoryPriceChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: Object.keys(categoryPriceData),
                datasets: [{ label: 'Avg Price (INR)', data: Object.values(categoryPriceData), backgroundColor: PALETTE }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true } }, plugins: { legend: { display: false } } }
        });

        // ---- Chart 7: Price Distribution Histogram ----
        new Chart(document.getElementById('priceDistChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: Object.keys(priceDistData),
                datasets: [{ label: 'Products', data: Object.values(priceDistData), backgroundColor: '#14B8A6', barPercentage: 1.0, categoryPercentage: 1.0 }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true } }, plugins: { legend: { display: false } } }
        });

        // ---- Chart 8: Brand Market Share ----
        new Chart(document.getElementById('brandChart').getContext('2d'), {
            type: 'doughnut',
            data: {
                labels: Object.keys(brandData),
                datasets: [{ data: Object.values(brandData), backgroundColor: ['#F97316','#6366F1','#EC4899','#84CC16','#14B8A6'] }]
            },
            options: { responsive: true, plugins: { legend: { position: 'bottom' } } }
        });

        // ---- Chart 9: Top Users ----
        new Chart(document.getElementById('topUsersChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: Object.keys(topUsersData),
                datasets: [{ label: 'Interactions', data: Object.values(topUsersData), backgroundColor: '#EC4899' }]
            },
            options: { indexAxis: 'y', responsive: true, plugins: { legend: { display: false } } }
        });

        // ---- Chart 10: User Activity Distribution ----
        new Chart(document.getElementById('userActivityDistChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: Object.keys(userActivityDistData),
                datasets: [{ label: 'Users', data: Object.values(userActivityDistData), backgroundColor: '#F59E0B' }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true } }, plugins: { legend: { display: false } } }
        });

        // ---- Chart 11: Hourly Activity ----
        new Chart(document.getElementById('hourlyChart').getContext('2d'), {
            type: 'line',
            data: {
                labels: Object.keys(hourlyData),
                datasets: [{
                    label: 'Interactions', data: Object.values(hourlyData),
                    borderColor: '#8B5CF6', backgroundColor: 'rgba(139,92,246,0.1)',
                    fill: true, tension: 0.4
                }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true } } }
        });

        // ---- Chart 12: Weekend vs Weekday ----
        new Chart(document.getElementById('weekendChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: ['Weekday', 'Weekend'],
                datasets: [{
                    label: 'Interactions',
                    data: [weekendData.weekday || 0, weekendData.weekend || 0],
                    backgroundColor: ['#3B82F6', '#F97316']
                }]
            },
            options: { responsive: true, plugins: { legend: { display: false } }, scales: { y: { beginAtZero: true } } }
        });

        // ---- Chart 13: Revenue by Category ----
        new Chart(document.getElementById('categoryRevenueChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: Object.keys(categoryRevenueData),
                datasets: [{ label: 'Revenue (INR)', data: Object.values(categoryRevenueData), backgroundColor: PALETTE }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true } }, plugins: { legend: { display: false } } }
        });

        // ---- Chart 14: Daily Revenue Trend ----
        new Chart(document.getElementById('dailyRevenueChart').getContext('2d'), {
            type: 'line',
            data: {
                labels: Object.keys(dailyRevenueData),
                datasets: [{
                    label: 'Revenue (INR)', data: Object.values(dailyRevenueData),
                    borderColor: '#10B981', backgroundColor: 'rgba(16,185,129,0.1)',
                    fill: true, tension: 0.3, pointRadius: 2
                }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true }, x: { ticks: { maxTicksLimit: 15 } } } }
        });

        // ---- Chart 15: Purchase Rate by Category ----
        new Chart(document.getElementById('purchaseRateChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: Object.keys(purchaseRateData),
                datasets: [{ label: 'Purchase Rate %', data: Object.values(purchaseRateData), backgroundColor: '#EF4444' }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true, max: 100 } }, plugins: { legend: { display: false } } }
        });

        // ---- Chart 16: Rating Distribution ----
        new Chart(document.getElementById('ratingDistChart').getContext('2d'), {
            type: 'bar',
            data: {
                labels: Object.keys(ratingDistData),
                datasets: [{ label: 'Count', data: Object.values(ratingDistData), backgroundColor: '#8B5CF6' }]
            },
            options: { responsive: true, scales: { y: { beginAtZero: true } }, plugins: { legend: { display: false } } }
        });

        // Refresh data function
        function refreshData() {
            location.reload();
        }

        // Auto-refresh every 60 seconds
        setTimeout(() => { location.reload(); }, 60000);
    </script>
</body>
</html>
"""

@dashboard_app.get("/", response_class=HTMLResponse)
async def dashboard():
    """Main dashboard page with comprehensive analytics."""
    try:
        with open("data/processed/products.json", "r") as f:
            products = json.load(f)
        with open("data/processed/user_interactions.json", "r") as f:
            interactions = json.load(f)
    except Exception:
        products = []
        interactions = []

    # ---- Basic metrics ----
    user_ids = set(i['user_id'] for i in interactions) if interactions else set()
    total_users = len(user_ids)
    total_products = len(products)
    total_interactions = len(interactions)
    purchase_interactions = [i for i in interactions if i.get('interaction_type') == 'purchase']
    total_purchases = len(purchase_interactions)
    prices = [p.get('price', 0) for p in products if p.get('price')]
    avg_price = round(sum(prices) / len(prices), 2) if prices else 0
    total_revenue = round(sum(i.get('price', 0) for i in purchase_interactions), 0)

    # ---- 1. Category distribution ----
    category_counts = Counter(p.get('category', 'unknown') for p in products)

    # ---- 2. Interaction types ----
    interaction_counts = Counter(i.get('interaction_type', 'unknown') for i in interactions)

    # ---- 3. Daily trend ----
    daily_counts = {}
    for i in interactions:
        ts = i.get('timestamp', '')
        day = ts[:10] if ts else 'unknown'
        daily_counts[day] = daily_counts.get(day, 0) + 1
    daily_trend = dict(sorted(daily_counts.items()))

    # ---- 4. Price category distribution ----
    price_cat_counts = Counter(p.get('price_category', 'unknown') for p in products)

    # ---- 5. Top 10 products by interactions ----
    product_interaction_counts = Counter(i.get('product_id', 'unknown') for i in interactions)
    top_products = dict(product_interaction_counts.most_common(10))

    # ---- 6. Category vs avg price ----
    cat_prices = {}
    for p in products:
        cat = p.get('category', 'unknown')
        cat_prices.setdefault(cat, []).append(p.get('price', 0))
    category_price = {cat: round(sum(prs) / len(prs), 2) for cat, prs in sorted(cat_prices.items(), key=lambda x: -len(x[1]))}

    # ---- 7. Price distribution histogram ----
    price_bins = {}
    for p in prices:
        bin_label = f"{int(p // 200) * 200}-{int(p // 200) * 200 + 199}"
        price_bins[bin_label] = price_bins.get(bin_label, 0) + 1
    price_dist = dict(sorted(price_bins.items(), key=lambda x: int(x[0].split('-')[0])))

    # ---- 8. Brand market share ----
    brand_counts = Counter(p.get('brand', 'unknown') for p in products)

    # ---- 9. Top 10 users ----
    user_interaction_counts = Counter(i.get('user_id', 'unknown') for i in interactions)
    top_users = dict(user_interaction_counts.most_common(10))

    # ---- 10. User activity distribution ----
    user_counts_list = list(user_interaction_counts.values())
    activity_bins = {}
    for c in user_counts_list:
        if c <= 5:
            activity_bins['1-5'] = activity_bins.get('1-5', 0) + 1
        elif c <= 20:
            activity_bins['6-20'] = activity_bins.get('6-20', 0) + 1
        elif c <= 50:
            activity_bins['21-50'] = activity_bins.get('21-50', 0) + 1
        elif c <= 100:
            activity_bins['51-100'] = activity_bins.get('51-100', 0) + 1
        elif c <= 500:
            activity_bins['101-500'] = activity_bins.get('101-500', 0) + 1
        else:
            activity_bins['500+'] = activity_bins.get('500+', 0) + 1

    # ---- 11. Hourly activity ----
    hourly_counts = {}
    for i in interactions:
        h = i.get('hour')
        if h is not None:
            hourly_counts[int(h)] = hourly_counts.get(int(h), 0) + 1
    hourly_data = {str(h): hourly_counts.get(h, 0) for h in range(24)}

    # ---- 12. Weekend vs weekday ----
    weekend_data = {'weekday': 0, 'weekend': 0}
    for i in interactions:
        is_wk = i.get('is_weekend')
        if is_wk == 1:
            weekend_data['weekend'] += 1
        else:
            weekend_data['weekday'] += 1

    # ---- Product lookup (for fast category resolution) ----
    pid_to_cat = {p.get('product_id', ''): p.get('category', 'unknown') for p in products}

    # ---- 13. Revenue by category ----
    cat_revenue = {}
    for i in purchase_interactions:
        cat = pid_to_cat.get(i.get('product_id', ''), 'unknown')
        cat_revenue[cat] = cat_revenue.get(cat, 0) + i.get('price', 0)
    category_revenue = {k: round(v, 0) for k, v in sorted(cat_revenue.items(), key=lambda x: -x[1])}

    # ---- 14. Daily revenue trend ----
    daily_rev = {}
    for i in purchase_interactions:
        ts = i.get('timestamp', '')
        day = ts[:10] if ts else 'unknown'
        daily_rev[day] = daily_rev.get(day, 0) + i.get('price', 0)
    daily_revenue = {k: round(v, 0) for k, v in sorted(daily_rev.items())}

    # ---- 15. Purchase rate by category ----
    cat_total = Counter()
    cat_purchases = Counter()
    for i in interactions:
        cat = pid_to_cat.get(i.get('product_id', ''), 'unknown')
        cat_total[cat] += 1
        if i.get('interaction_type') == 'purchase':
            cat_purchases[cat] += 1
    purchase_rate = {}
    for cat in sorted(cat_total, key=cat_total.get, reverse=True):
        rate = round((cat_purchases.get(cat, 0) / cat_total[cat]) * 100, 1) if cat_total[cat] > 0 else 0
        purchase_rate[cat] = rate

    # ---- 16. Rating distribution ----
    rating_counts = Counter()
    for i in interactions:
        r = i.get('rating')
        if r is not None:
            rating_counts[round(float(r), 1)] += 1
    rating_dist = dict(sorted(rating_counts.items()))

    # ---- Format revenue for display ----
    def fmt_num(n):
        if n >= 1_00_00_000:
            return f"{n/1_00_00_000:.1f}Cr"
        if n >= 1_00_000:
            return f"{n/1_00_000:.1f}L"
        if n >= 1000:
            return f"{n/1000:.1f}K"
        return str(int(n))

    return DASHBOARD_HTML.replace("{{ total_users }}", fmt_num(total_users)
    ).replace("{{ total_products }}", str(total_products)
    ).replace("{{ total_interactions }}", fmt_num(total_interactions)
    ).replace("{{ total_purchases }}", fmt_num(total_purchases)
    ).replace("{{ avg_price }}", f"₹{avg_price:,.0f}"
    ).replace("{{ total_revenue }}", f"₹{fmt_num(total_revenue)}"
    ).replace("{{ timestamp }}", datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ).replace("{{ category_data | safe }}", json.dumps(dict(category_counts.most_common()))
    ).replace("{{ interaction_data | safe }}", json.dumps(dict(interaction_counts))
    ).replace("{{ daily_trend_data | safe }}", json.dumps(daily_trend)
    ).replace("{{ price_category_data | safe }}", json.dumps(dict(price_cat_counts))
    ).replace("{{ top_products_data | safe }}", json.dumps(top_products)
    ).replace("{{ category_price_data | safe }}", json.dumps(category_price)
    ).replace("{{ price_dist_data | safe }}", json.dumps(price_dist)
    ).replace("{{ brand_data | safe }}", json.dumps(dict(brand_counts.most_common(5)))
    ).replace("{{ top_users_data | safe }}", json.dumps(top_users)
    ).replace("{{ user_activity_dist_data | safe }}", json.dumps(activity_bins)
    ).replace("{{ hourly_data | safe }}", json.dumps(hourly_data)
    ).replace("{{ weekend_data | safe }}", json.dumps(weekend_data)
    ).replace("{{ category_revenue_data | safe }}", json.dumps(category_revenue)
    ).replace("{{ daily_revenue_data | safe }}", json.dumps(daily_revenue)
    ).replace("{{ purchase_rate_data | safe }}", json.dumps(purchase_rate)
    ).replace("{{ rating_dist_data | safe }}", json.dumps(rating_dist)
    )

@dashboard_app.get("/api/stats")
async def get_stats():
    """Get system statistics as JSON."""
    try:
        with open("data/processed/products.json", "r") as f:
            products = json.load(f)
        with open("data/processed/user_interactions.json", "r") as f:
            interactions = json.load(f)
    except:
        products = []
        interactions = []
    
    total_users = len(set(i['user_id'] for i in interactions)) if interactions else 0
    total_products = len(products) if products else 0
    total_interactions = len(interactions) if interactions else 0
    
    return {
        "total_users": total_users,
        "total_products": total_products,
        "total_interactions": total_interactions,
        "timestamp": datetime.now().isoformat()
    }

if __name__ == "__main__":
    logger.info("Starting Recommendation System Dashboard")
    logger.info("Dashboard available at: http://localhost:8080")
    
    uvicorn.run(
        dashboard_app,
        host="0.0.0.0",
        port=8080,
        log_level="info"
    )
