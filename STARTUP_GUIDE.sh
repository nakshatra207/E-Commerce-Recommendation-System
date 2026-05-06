#!/bin/bash

# ============================================================================
# OPTIONAL: Enable Auto-Start on System Boot (Advanced)
# ============================================================================
# This guide helps you set up automatic startup of the recommendation system
# when your computer boots up
# ============================================================================

# METHOD 1: Add to crontab (Recommended)
# ====================================
# To auto-start the system on reboot, run:
#
#   crontab -e
#
# And add this line:
#
#   @reboot sleep 10 && cd /home/nakshatra/bigdata/ecommerce-recommendation-system && bash SETUP_AND_RUN.sh > /tmp/recsys-startup.log 2>&1
#
# This will automatically start all services 10 seconds after boot.


# METHOD 2: Create a systemd service (Advanced Linux)
# ===================================================
# Run these commands as root or with sudo:
#
#   sudo tee /etc/systemd/system/ecommerce-recsys.service > /dev/null << EOF
#   [Unit]
#   Description=E-Commerce Recommendation System
#   After=network.target
#   
#   [Service]
#   Type=forking
#   User=nakshatra
#   WorkingDirectory=/home/nakshatra/bigdata/ecommerce-recommendation-system
#   ExecStart=/home/nakshatra/bigdata/ecommerce-recommendation-system/SETUP_AND_RUN.sh
#   Restart=on-failure
#   RestartSec=10
#   
#   [Install]
#   WantedBy=multi-user.target
#   EOF
#
#   sudo systemctl daemon-reload
#   sudo systemctl enable ecommerce-recsys
#   sudo systemctl start ecommerce-recsys
#
# Then check status with:
#   sudo systemctl status ecommerce-recsys


# METHOD 3: Simple shell alias (Quickest)
# ========================================
# Add this to your ~/.bashrc or ~/.zshrc:
#
#   alias start-recsys="cd /home/nakshatra/bigdata/ecommerce-recommendation-system && bash SETUP_AND_RUN.sh"
#   alias stop-recsys="cd /home/nakshatra/bigdata/ecommerce-recommendation-system && bash STOP_ALL.sh"
#   alias logs-recsys="cd /home/nakshatra/bigdata/ecommerce-recommendation-system && tail -f logs/api.log"
#
# Then just run:
#   start-recsys
#   stop-recsys
#   logs-recsys


# ============================================================================
# QUICK REFERENCE: All Available Commands
# ============================================================================

# START everything
# bash SETUP_AND_RUN.sh

# STOP everything  
# bash STOP_ALL.sh

# Check if services are running
# jps                                    # Hadoop
# ps aux | grep simple_api.py            # API
# ps aux | grep simple_dashboard.py      # Dashboard
# redis-cli ping                         # Redis

# View service URLs
# http://localhost:9870                  # Hadoop Dashboard
# http://localhost:8080                  # Recommendation Dashboard
# http://localhost:8000/docs             # API Documentation
# http://localhost:8000/health           # API Health

# Test the API
# curl -X POST "http://localhost:8000/recommendations" \
#   -H "Content-Type: application/json" \
#   -d '{"user_id": "user_000001", "num_recommendations": 5}'

# View logs
# tail -f logs/api.log
# tail -f logs/dashboard.log
# tail -f /usr/local/hadoop/logs/*.log

# Kill specific services (if needed)
# pkill -f simple_api.py
# pkill -f simple_dashboard.py
# $HADOOP_HOME/bin/hdfs --daemon stop namenode
# $HADOOP_HOME/bin/hdfs --daemon stop datanode

# ============================================================================
# Environment Variables
# ============================================================================

# HADOOP_HOME should be set to your Hadoop installation
export HADOOP_HOME=${HADOOP_HOME:-/usr/local/hadoop}

# Java home
export JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}

# Project directory
PROJECT_DIR="/home/nakshatra/bigdata/ecommerce-recommendation-system"

# ============================================================================
# Port Reference
# ============================================================================

# 9870  - Hadoop NameNode Web UI
# 9000  - Hadoop HDFS (internal)
# 9001  - Hadoop JobTracker (internal)
# 8000  - FastAPI Server
# 8080  - Dashboard
# 6379  - Redis (optional)

# ============================================================================
# Troubleshooting Quick Commands
# ============================================================================

# Check if all ports are listening
echo "Checking ports..."
netstat -tlnp 2>/dev/null | grep -E '9870|8000|8080|6379' || ss -tlnp | grep -E '9870|8000|8080|6379'

# Check running Java processes
echo "Java processes:"
jps -l

# Check running Python services
echo "Python services:"
ps aux | grep python | grep -E 'simple_api|simple_dashboard'

# Check Hadoop status
echo "Hadoop status:"
$HADOOP_HOME/bin/hdfs dfsadmin -report

# Check HDFS file system
echo "HDFS file listing:"
$HADOOP_HOME/bin/hdfs dfs -ls /

# ============================================================================
# File Structure
# ============================================================================

# Project directory layout:
#
# /home/nakshatra/bigdata/ecommerce-recommendation-system/
# ├── SETUP_AND_RUN.sh           ← RUN THIS TO START
# ├── STOP_ALL.sh                ← RUN THIS TO STOP
# ├── QUICK_START.md             ← QUICK REFERENCE
# ├── STARTUP_GUIDE.sh           ← THIS FILE
# ├── config/                    ← Hadoop configuration
# ├── data/                      ← Data files
# ├── src/
# │   ├── api/
# │   │   └── simple_api.py      ← API Server
# │   └── preprocessing/         ← Data processing
# ├── monitoring/
# │   └── simple_dashboard.py    ← Dashboard
# ├── logs/                      ← Log files
# └── recsys-env/                ← Python virtual environment

# ============================================================================
