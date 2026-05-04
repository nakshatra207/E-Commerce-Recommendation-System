#!/bin/bash
# Complete script to run the E-Commerce Recommendation System
# This script sets up and runs all components of the project

echo "🚀 Starting E-Commerce Recommendation System"
echo "==========================================="

# Navigate to project directory (if not already there)
cd /home/nakshatra/bigdata/ecommerce-recommendation-system

# Activate virtual environment
echo "Activating virtual environment..."
source recsys-env/bin/activate

# Install dependencies if needed
echo "Installing Python dependencies..."
pip install -r requirements.txt

# Start Hadoop services
echo "Starting Hadoop HDFS..."
export HADOOP_HOME=/usr/local/hadoop
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
# Check if namenode is running
if ! pgrep -f "NameNode" > /dev/null; then
    # Format namenode if not formatted (first run)
    if ! hdfs dfs -ls / >/dev/null 2>&1; then
        echo "Formatting namenode..."
        hdfs namenode -format -force -y
    fi
    hdfs --daemon start namenode
    sleep 3
else
    echo "Namenode already running"
fi
# Check if datanode is running
if ! pgrep -f "DataNode" > /dev/null; then
    hdfs --daemon start datanode
    sleep 2
else
    echo "Datanode already running"
fi

# Start Redis (if available)
echo "Starting Redis..."
if ! pgrep -f "redis-server" > /dev/null; then
    redis-server --daemonize yes 2>/dev/null || echo "Redis not available or requires sudo"
else
    echo "Redis already running"
fi
sleep 2

# Prepare data
echo "Preparing data..."
if [ -f "Amazon Sale Report.csv" ]; then
    echo "Using Amazon Sale Report.csv"
    python src/preprocessing/amazon_sales_adapter.py --input "Amazon Sale Report.csv"
else
    echo "Amazon dataset not found, generating sample data..."
    python scripts/generate_sample_data.py
fi

python src/preprocessing/simple_data_cleaner.py

# Create logs directory
mkdir -p logs

# Start API server
echo "Starting API server on port 8000..."
pkill -f simple_api.py 2>/dev/null
nohup python src/api/simple_api.py > logs/api.log 2>&1 &
sleep 3

# Start dashboard
echo "Starting dashboard on port 8080..."
pkill -f simple_dashboard.py 2>/dev/null
nohup python monitoring/simple_dashboard.py > logs/dashboard.log 2>&1 &
sleep 3

echo "System started successfully!"
echo "API available at: http://localhost:8000"
echo "Dashboard available at: http://localhost:8080"
echo "HDFS UI at: http://localhost:9870"
echo ""
echo "To stop the system, run: pkill -f 'simple_api.py|simple_dashboard.py' && hdfs --daemon stop namenode && hdfs --daemon stop datanode"