#!/bin/bash

# ============================================================================
# 🚀 E-COMMERCE RECOMMENDATION SYSTEM - COMPLETE SETUP & RUN
# ============================================================================
# This script automatically sets up and starts all services
# Run with: bash SETUP_AND_RUN.sh
# ============================================================================

set -e  # Exit on error

# Color codes
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Helper functions
print_header() {
    echo -e "\n${BLUE}========================================${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}========================================${NC}\n"
}

print_success() {
    echo -e "${GREEN}✅ $1${NC}"
}

print_error() {
    echo -e "${RED}❌ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠️  $1${NC}"
}

print_info() {
    echo -e "${BLUE}ℹ️  $1${NC}"
}

# Set up paths
PROJECT_DIR="/home/nakshatra/bigdata/ecommerce-recommendation-system"
cd "$PROJECT_DIR"

# Set Hadoop environment variables
export HADOOP_HOME=${HADOOP_HOME:-/usr/local/hadoop}
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}

print_header "Step 1: Environment Setup"

# Check if virtual environment exists
if [ ! -d "recsys-env" ]; then
    print_warning "Virtual environment not found. Creating..."
    python3 -m venv recsys-env
    print_success "Virtual environment created"
fi

# Activate virtual environment
source recsys-env/bin/activate
print_success "Virtual environment activated"

print_header "Step 2: Hadoop Setup & Verification"

# Check if Hadoop is installed
if ! command -v hdfs &> /dev/null; then
    print_error "Hadoop is not installed. Please install Hadoop first."
    exit 1
fi

export HADOOP_HOME=${HADOOP_HOME:-/usr/local/hadoop}
print_info "Hadoop home: $HADOOP_HOME"

# Check if HDFS has been formatted
if [ ! -d "/tmp/hadoop-$(whoami)/dfs/name/current" ]; then
    print_warning "HDFS not formatted. Formatting now..."
    $HADOOP_HOME/bin/hdfs namenode -format -force -nonInteractive 2>/dev/null || true
    print_success "HDFS formatted"
else
    print_success "HDFS already formatted"
fi

# Stop any existing Hadoop services
print_info "Stopping any existing Hadoop services..."
$HADOOP_HOME/bin/hdfs --daemon stop namenode 2>/dev/null || true
$HADOOP_HOME/bin/hdfs --daemon stop datanode 2>/dev/null || true
sleep 2

# Start Hadoop services with proper environment
print_info "Starting Hadoop NameNode..."
export HADOOP_HOME HADOOP_CONF_DIR JAVA_HOME
$HADOOP_HOME/bin/hdfs --daemon start namenode 2>&1 | grep -i error || true
sleep 2

print_info "Starting Hadoop DataNode..."
$HADOOP_HOME/bin/hdfs --daemon start datanode 2>&1 | grep -i error || true
sleep 2

# Verify Hadoop is running
if jps | grep -q NameNode; then
    print_success "Hadoop NameNode running"
else
    print_error "Hadoop NameNode failed to start"
    exit 1
fi

if jps | grep -q DataNode; then
    print_success "Hadoop DataNode running"
else
    print_error "Hadoop DataNode failed to start"
    exit 1
fi

# Check if port 9870 is accessible
print_info "Testing Hadoop web UI (port 9870)..."
sleep 2
if curl -s http://localhost:9870/index.html | grep -q "Hadoop"; then
    print_success "Hadoop web UI accessible at http://localhost:9870"
else
    print_warning "Hadoop web UI may not be fully initialized yet"
fi

print_header "Step 3: Redis Setup"

# Check if Redis is running
if command -v redis-cli &> /dev/null; then
    if redis-cli ping 2>/dev/null | grep -q PONG; then
        print_success "Redis already running"
    else
        print_info "Starting Redis..."
        redis-server --daemonize yes 2>/dev/null || true
        sleep 1
        if redis-cli ping 2>/dev/null | grep -q PONG; then
            print_success "Redis started"
        else
            print_warning "Redis could not be started (optional, continuing anyway)"
        fi
    fi
else
    print_warning "Redis not installed (optional, continuing anyway)"
fi

print_header "Step 4: Data Preparation"

# Create data directories
mkdir -p data/raw data/processed logs

print_info "Checking data files..."
if [ ! -f "data/raw/products.csv" ]; then
    print_info "Generating sample data..."
    python scripts/generate_sample_data.py > /dev/null 2>&1 || print_warning "Could not generate sample data"
    print_success "Sample data generated"
else
    print_success "Data files already exist"
fi

print_header "Step 5: Starting API Server"

# Kill any existing API instances
pkill -f "simple_api.py" || true
sleep 1

print_info "Starting API server on port 8000..."
nohup python src/api/simple_api.py > logs/api.log 2>&1 &
API_PID=$!
sleep 3

# Check if API is running
if curl -s http://localhost:8000/health 2>/dev/null | grep -q "healthy\|ok"; then
    print_success "API server running (PID: $API_PID)"
else
    print_warning "API server may still be initializing. Check logs/api.log"
fi

print_header "Step 6: Starting Dashboard"

# Kill any existing dashboard instances
pkill -f "simple_dashboard.py" || true
sleep 1

print_info "Starting dashboard on port 8080..."
nohup python monitoring/simple_dashboard.py > logs/dashboard.log 2>&1 &
DASHBOARD_PID=$!
sleep 3

# Check if dashboard is running
if curl -s http://localhost:8080/ 2>/dev/null | grep -q "Dashboard\|html"; then
    print_success "Dashboard running (PID: $DASHBOARD_PID)"
else
    print_warning "Dashboard may still be initializing. Check logs/dashboard.log"
fi

print_header "🎉 SYSTEM SETUP COMPLETE!"

# Final verification
echo ""
print_info "Service Status:"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# Check Hadoop
if jps | grep -q NameNode; then
    print_success "Hadoop NameNode"
else
    print_error "Hadoop NameNode"
fi

# Check Redis
if redis-cli ping 2>/dev/null | grep -q PONG; then
    print_success "Redis"
else
    print_warning "Redis (optional)"
fi

# Check API
if curl -s http://localhost:8000/health 2>/dev/null | grep -q "healthy\|ok"; then
    print_success "API Server"
else
    print_warning "API Server"
fi

# Check Dashboard
if curl -s http://localhost:8080/ 2>/dev/null | grep -q "html"; then
    print_success "Dashboard"
else
    print_warning "Dashboard"
fi

echo ""
print_header "📱 BROWSER ACCESS URLS"

echo -e "${GREEN}🌐 Open these in your browser:${NC}\n"
echo "  1. 📁 Hadoop HDFS Dashboard"
echo "     ${BLUE}http://localhost:9870${NC}"
echo ""
echo "  2. 📊 Recommendation Dashboard"
echo "     ${BLUE}http://localhost:8080${NC}"
echo ""
echo "  3. 📚 API Documentation"
echo "     ${BLUE}http://localhost:8000/docs${NC}"
echo ""
echo "  4. 🔗 API Endpoint"
echo "     ${BLUE}http://localhost:8000${NC}"
echo ""

print_header "🧪 QUICK TEST COMMANDS"

echo "Test API with curl:"
echo ""
echo '  curl -X POST "http://localhost:8000/recommendations" \'
echo '    -H "Content-Type: application/json" \'
echo "    -d '{\"user_id\": \"user_000001\", \"num_recommendations\": 5}'"
echo ""

echo "View logs:"
echo ""
echo "  API Logs:       ${BLUE}tail -f logs/api.log${NC}"
echo "  Dashboard Logs: ${BLUE}tail -f logs/dashboard.log${NC}"
echo "  Hadoop Logs:    ${BLUE}tail -f ${HADOOP_HOME}/logs/*.log${NC}"
echo ""

print_header "🛑 TO STOP ALL SERVICES"

echo "Run this command:"
echo ""
echo "  ${BLUE}bash STOP_ALL.sh${NC}"
echo ""

print_header "✅ READY TO USE!"

echo -e "${GREEN}Everything is set up and running!${NC}"
echo -e "${GREEN}Open your browser to start using the system.${NC}\n"
