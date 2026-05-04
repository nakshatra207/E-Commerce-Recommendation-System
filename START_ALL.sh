#!/bin/bash
# ===========================================
# 🚀 E-COMMERCE RECOMMENDATION SYSTEM - START ALL
# ===========================================
# Copy this entire command and paste in terminal

echo "🚀 STARTING E-COMMERCE RECOMMENDATION SYSTEM"
echo "==========================================="

cd /home/nakshatra/bigdata/ecommerce-recommendation-system

# 1️⃣ Start Hadoop HDFS
echo "📁 Starting Hadoop HDFS..."
hdfs --daemon start namenode 2>/dev/null
hdfs --daemon start datanode 2>/dev/null
sleep 2

# 2️⃣ Start Redis
echo "💾 Starting Redis..."
sudo systemctl start redis-server 2>/dev/null || redis-server --daemonize yes 2>/dev/null
sleep 1

# 3️⃣ Build raw data from Amazon dataset or fallback samples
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

# 4️⃣ Create logs directory
mkdir -p logs

# 5️⃣ Start API Server
echo "🔌 Starting API Server on port 8000..."
pkill -f simple_api.py 2>/dev/null
nohup python src/api/simple_api.py > logs/api.log 2>&1 &
sleep 3

# 6️⃣ Start Dashboard
echo "📊 Starting Dashboard on port 8080..."
pkill -f simple_dashboard.py 2>/dev/null
nohup python monitoring/simple_dashboard.py > logs/dashboard.log 2>&1 &
sleep 3

# 7️⃣ Open all dashboards
echo "🌐 Opening all dashboards..."
xdg-open http://localhost:9870 2>/dev/null &
sleep 1
xdg-open http://localhost:8080 2>/dev/null &
sleep 1
xdg-open http://localhost:8000/docs 2>/dev/null &
sleep 1

# 8️⃣ Verify services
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
echo "📚 API Documentation:   http://localhost:8000/docs"
echo "🔌 API Endpoint:       http://localhost:8000"
echo ""
echo "💡 Quick Test:"
echo 'curl -X POST "http://localhost:8000/recommendations" -H "Content-Type: application/json" -d '"'"'{"user_id": "user_000001", "num_recommendations": 5}'"'"
