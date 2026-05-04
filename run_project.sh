#!/bin/bash
# One command to run the entire E-Commerce Recommendation System

echo "🚀 STARTING E-COMMERCE RECOMMENDATION SYSTEM"
echo "==========================================="

# 1. Start Hadoop HDFS
echo "📁 Starting Hadoop HDFS..."
hdfs --daemon start namenode 2>/dev/null
hdfs --daemon start datanode 2>/dev/null
sleep 2

# 2. Start Redis
echo "💾 Starting Redis..."
sudo systemctl start redis-server 2>/dev/null || redis-server --daemonize yes 2>/dev/null
sleep 1

# 3. Build raw data from Amazon dataset or fallback samples
echo "📊 Preparing raw data..."
source recsys-env/bin/activate
if [ -f "Amazon Sale Report.csv" ]; then
    echo "   Using Amazon Sale Report.csv"
    python src/preprocessing/amazon_sales_adapter.py --input "Amazon Sale Report.csv" > /dev/null 2>&1
elif [ ! -f "data/raw/products.csv" ] || [ ! -f "data/raw/user_interactions.csv" ]; then
    echo "   Amazon dataset missing, generating synthetic sample data"
    python scripts/generate_sample_data.py > /dev/null 2>&1
fi

if [ ! -f "data/processed/products.json" ] || [ ! -f "data/processed/user_interactions.json" ]; then
    python src/preprocessing/simple_data_cleaner.py > /dev/null 2>&1
fi

# 4. Start API Server
echo "🔌 Starting API Server on port 8000..."
pkill -f simple_api.py 2>/dev/null
nohup python src/api/simple_api.py > logs/api.log 2>&1 &
sleep 3

# 5. Start Dashboard
echo "📊 Starting Dashboard on port 8080..."
pkill -f simple_dashboard.py 2>/dev/null
nohup python monitoring/simple_dashboard.py > logs/dashboard.log 2>&1 &
sleep 3

# 6. Open all dashboards in browser
echo "🌐 Opening all dashboards..."
xdg-open http://localhost:9870 2>/dev/null || open http://localhost:9870 2>/dev/null || echo "Open manually: http://localhost:9870 (HDFS)"
sleep 2
xdg-open http://localhost:8080 2>/dev/null || open http://localhost:8080 2>/dev/null || echo "Open manually: http://localhost:8080 (Dashboard)"
sleep 2
xdg-open http://localhost:8000/docs 2>/dev/null || open http://localhost:8000/docs 2>/dev/null || echo "Open manually: http://localhost:8000/docs (API Docs)"

# 7. Verify services
echo ""
echo "✅ VERIFICATION"
echo "=============="
echo -n "Hadoop: " && jps | grep -q NameNode && echo "✅ Running" || echo "❌ Not running"
echo -n "Redis:  " && redis-cli ping 2>/dev/null | grep -q PONG && echo "✅ Running" || echo "❌ Not running"
echo -n "API:    " && curl -s http://localhost:8000/health 2>/dev/null | grep -q healthy && echo "✅ Running" || echo "❌ Not running"
echo -n "Dash:   " && curl -s http://localhost:8080/ 2>/dev/null | grep -q Dashboard && echo "✅ Running" || echo "❌ Not running"

echo ""
echo "🎉 SYSTEM READY!"
echo "================"
echo "📁 HDFS Dashboard:    http://localhost:9870"
echo "📊 Recommendation UI:  http://localhost:8080"
echo "🔌 API Docs:           http://localhost:8000/docs"
echo "🔌 API Endpoint:       http://localhost:8000"
echo ""
echo "💡 Run this anytime with: ./run_project.sh"
