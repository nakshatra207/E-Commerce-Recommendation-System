#!/bin/bash

# ============================================================================
# 🛑 E-COMMERCE RECOMMENDATION SYSTEM - STOP ALL SERVICES
# ============================================================================
# This script stops all running services gracefully
# Run with: bash STOP_ALL.sh
# ============================================================================

# Color codes
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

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

print_info() {
    echo -e "${BLUE}ℹ️  $1${NC}"
}

print_header "🛑 STOPPING ALL SERVICES"

PROJECT_DIR="/home/nakshatra/bigdata/ecommerce-recommendation-system"
HADOOP_HOME=${HADOOP_HOME:-/usr/local/hadoop}
HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}

cd "$PROJECT_DIR"

# Stop API Server
print_info "Stopping API Server..."
pkill -f "simple_api.py" 2>/dev/null && print_success "API Server stopped" || print_info "API Server not running"

# Stop Dashboard
print_info "Stopping Dashboard..."
pkill -f "simple_dashboard.py" 2>/dev/null && print_success "Dashboard stopped" || print_info "Dashboard not running"

# Stop Hadoop services
print_info "Stopping Hadoop DataNode..."
$HADOOP_HOME/bin/hdfs --daemon stop datanode 2>/dev/null && print_success "DataNode stopped" || print_info "DataNode not running"

print_info "Stopping Hadoop NameNode..."
$HADOOP_HOME/bin/hdfs --daemon stop namenode 2>/dev/null && print_success "NameNode stopped" || print_info "NameNode not running"

sleep 2

# Verify all services are stopped
print_header "Verification"

if ! jps | grep -q "NameNode\|DataNode"; then
    print_success "All Hadoop services stopped"
else
    print_error "Some Hadoop services are still running"
fi

if ! pgrep -f "simple_api.py" > /dev/null; then
    print_success "API Server stopped"
else
    print_error "API Server is still running"
fi

if ! pgrep -f "simple_dashboard.py" > /dev/null; then
    print_success "Dashboard stopped"
else
    print_error "Dashboard is still running"
fi

print_header "✅ All services stopped!"

echo ""
echo "To start the services again, run:"
echo -e "${BLUE}bash SETUP_AND_RUN.sh${NC}"
echo ""
