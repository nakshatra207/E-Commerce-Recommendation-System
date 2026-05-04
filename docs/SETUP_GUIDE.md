# E-Commerce Recommendation System - Setup Guide

This comprehensive guide will help you set up and deploy the e-commerce recommendation system using big data technologies.

## Table of Contents

1. [Prerequisites](#prerequisites)
2. [System Architecture](#system-architecture)
3. [Installation Steps](#installation-steps)
4. [Configuration](#configuration)
5. [Data Preparation](#data-preparation)
6. [Running the System](#running-the-system)
7. [API Usage](#api-usage)
8. [Monitoring](#monitoring)
9. [Troubleshooting](#troubleshooting)

## Prerequisites

### Hardware Requirements

- **Minimum**: 8GB RAM, 4 CPU cores, 100GB storage
- **Recommended**: 16GB RAM, 8 CPU cores, 500GB storage
- **Production**: 32GB+ RAM, 16+ CPU cores, 1TB+ storage

### Software Requirements

#### Core Technologies
- **Java**: OpenJDK 8 or 11
- **Python**: 3.9 or higher
- **Hadoop**: 3.3.x
- **Apache Spark**: 3.4.x
- **Apache Kafka**: 2.8.x or higher
- **Redis**: 6.x or higher

#### Development Tools
- **Git**: For version control
- **Maven**: For Java project building (3.6+)
- **pip**: Python package manager
- **Docker**: Optional, for containerization

#### Operating System
- Linux (Ubuntu 20.04+ recommended)
- macOS (with some limitations)
- Windows (WSL2 recommended)

## System Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Web Frontend  │    │   Mobile App    │    │   Third Party   │
│                 │    │                 │    │   Integrations  │
└─────────┬───────┘    └─────────┬───────┘    └─────────┬───────┘
          │                      │                      │
          └──────────────────────┼──────────────────────┘
                                 │
                    ┌─────────────┴─────────────┐
                    │      FastAPI Server       │
                    │   (Recommendation API)     │
                    └─────────────┬─────────────┘
                                 │
          ┌──────────────────────┼──────────────────────┐
          │                      │                      │
┌─────────┴───────┐    ┌─────────┴───────┐    ┌─────────┴───────┐
│   Redis Cache   │    │  Kafka Stream   │    │  Metrics Store  │
│                 │    │                 │    │                 │
└─────────────────┘    └─────────┬───────┘    └─────────────────┘
                                 │
                    ┌─────────────┴─────────────┐
                    │     Spark Cluster        │
                    │  (Content Filtering)     │
                    └─────────────┬─────────────┘
                                 │
                    ┌─────────────┴─────────────┐
                    │    Hadoop Cluster        │
                    │ (Collaborative Filtering)│
                    └───────────────────────────┘
```

## Installation Steps

### 1. System Preparation

```bash
# Update system packages
sudo apt update && sudo apt upgrade -y

# Install essential tools
sudo apt install -y curl wget git build-essential

# Create project user (optional but recommended)
sudo useradd -m recsys
sudo usermod -aG sudo recsys
su - recsys
```

### 2. Java Installation

```bash
# Install OpenJDK 11
sudo apt install -y openjdk-11-jdk

# Verify installation
java -version
javac -version

# Set JAVA_HOME
echo 'export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64' >> ~/.bashrc
echo 'export PATH=$PATH:$JAVA_HOME/bin' >> ~/.bashrc
source ~/.bashrc
```

### 3. Python Environment Setup

```bash
# Install Python 3.9+ if not available
sudo apt install -y python3.9 python3.9-pip python3.9-venv

# Create virtual environment
python3.9 -m venv recsys-env
source recsys-env/bin/activate

# Upgrade pip
pip install --upgrade pip
```

### 4. Hadoop Installation

```bash
# Download Hadoop
cd ~
wget https://downloads.apache.org/hadoop/common/hadoop-3.3.4/hadoop-3.3.4.tar.gz
tar -xzf hadoop-3.3.4.tar.gz
sudo mv hadoop-3.3.4 /usr/local/hadoop

# Set Hadoop environment variables
echo 'export HADOOP_HOME=/usr/local/hadoop' >> ~/.bashrc
echo 'export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop' >> ~/.bashrc
echo 'export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin' >> ~/.bashrc
source ~/.bashrc

# Configure Hadoop (see Configuration section)
```

### 5. Spark Installation

```bash
# Download Spark
cd ~
wget https://downloads.apache.org/spark/spark-3.4.1/spark-3.4.1-bin-hadoop3.tgz
tar -xzf spark-3.4.1-bin-hadoop3.tgz
sudo mv spark-3.4.1-bin-hadoop3 /usr/local/spark

# Set Spark environment variables
echo 'export SPARK_HOME=/usr/local/spark' >> ~/.bashrc
echo 'export PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin' >> ~/.bashrc
source ~/.bashrc
```

### 6. Kafka Installation

```bash
# Download Kafka
cd ~
wget https://downloads.apache.org/kafka/2.8.2/kafka_2.12-2.8.2.tgz
tar -xzf kafka_2.12-2.8.2.tgz
sudo mv kafka_2.12-2.8.2 /usr/local/kafka

# Set Kafka environment variables
echo 'export KAFKA_HOME=/usr/local/kafka' >> ~/.bashrc
echo 'export PATH=$PATH:$KAFKA_HOME/bin' >> ~/.bashrc
source ~/.bashrc
```

### 7. Redis Installation

```bash
# Install Redis
sudo apt install -y redis-server

# Start Redis service
sudo systemctl start redis-server
sudo systemctl enable redis-server

# Verify Redis is running
redis-cli ping
```

### 8. Project Setup

```bash
# Clone the project
cd ~
git clone <your-repository-url>
cd ecommerce-recommendation-system

# Install Python dependencies
source ~/recsys-env/bin/activate
pip install -r requirements.txt

# Build Java components
cd hadoop/mapreduce
mvn clean package
cd ../..
```

## Configuration

### 1. Hadoop Configuration

Copy the provided configuration files:

```bash
# Copy Hadoop configuration
cp config/hadoop-site.xml $HADOOP_HOME/etc/hadoop/

# Configure HDFS
sudo mkdir -p /data/hadoop/namenode
sudo mkdir -p /data/hadoop/datanode
sudo chown -R recsys:recsys /data/hadoop

# Format HDFS (only first time)
hdfs namenode -format
```

### 2. Spark Configuration

```bash
# Copy Spark configuration
cp config/spark-defaults.conf $SPARK_HOME/conf/

# Set up Spark environment
echo 'export PYSPARK_PYTHON=~/recsys-env/bin/python' >> ~/.bashrc
echo 'export SPARK_PYTHON=~/recsys-env/bin/python' >> ~/.bashrc
source ~/.bashrc
```

### 3. Kafka Configuration

```bash
# Copy Kafka configuration
cp config/kafka-server.properties $KAFKA_HOME/config/

# Create Kafka data directory
sudo mkdir -p /data/kafka
sudo chown -R recsys:recsys /data/kafka
```

### 4. Environment Variables

Create `.env` file:

```bash
# Create environment file
cat > .env << EOF
# Database Configuration
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_DB=0

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_INTERACTIONS_TOPIC=user-interactions
KAFKA_FEEDBACK_TOPIC=recommendation-feedback

# Spark Configuration
SPARK_MASTER=local[*]
SPARK_APP_NAME=ecommerce-recommendation

# API Configuration
API_HOST=0.0.0.0
API_PORT=8000
API_DEBUG=false

# Monitoring
DASHBOARD_HOST=0.0.0.0
DASHBOARD_PORT=8080
EOF
```

## Data Preparation

### 1. Create Sample Data

```bash
# Create data directories
mkdir -p data/{raw,processed,models}

# Generate sample data (optional)
python scripts/generate_sample_data.py
```

### 2. Data Schema

#### User Interactions (CSV)
```csv
user_id,product_id,interaction_type,rating,timestamp,session_id,device_type,price
user_001,prod_123,view,4.5,2023-01-01T10:30:00,session_001,mobile,299.99
user_001,prod_456,purchase,5.0,2023-01-01T11:15:00,session_001,mobile,499.99
```

#### Products (CSV)
```csv
product_id,category,subcategory,brand,price,description,features,created_at
prod_123,electronics,smartphones,Apple,299.99,"iPhone 12","128GB,5G",2023-01-01T00:00:00
prod_456,electronics,laptops,Dell,499.99,"Inspiron 15","16GB RAM,512GB SSD",2023-01-01T00:00:00
```

## Running the System

### 1. Start Hadoop Services

```bash
# Start HDFS
start-dfs.sh

# Start YARN
start-yarn.sh

# Verify services are running
jps
# Should show: NameNode, DataNode, ResourceManager, NodeManager
```

### 2. Start Kafka

```bash
# Start Zookeeper
$KAFKA_HOME/bin/zookeeper-server-start.sh -daemon $KAFKA_HOME/config/zookeeper.properties

# Start Kafka broker
$KAFKA_HOME/bin/kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties

# Create topics
$KAFKA_HOME/bin/kafka-topics.sh --create --topic user-interactions --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
$KAFKA_HOME/bin/kafka-topics.sh --create --topic recommendation-feedback --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
```

### 3. Data Preprocessing

```bash
# Activate Python environment
source ~/recsys-env/bin/activate

# Run data cleaning
python src/preprocessing/data_cleaner.py

# Run feature engineering
python src/preprocessing/feature_engineering.py
```

### 4. Train Recommendation Models

```bash
# Run collaborative filtering (MapReduce)
hadoop jar hadoop/mapreduce/collaborative-filtering.jar \
  CollaborativeFilteringDriver \
  data/processed/interaction_matrix.parquet \
  data/models/collaborative_output

# Run content-based filtering (Spark)
spark-submit --master yarn \
  hadoop/spark/content_based_filtering.py
```

### 5. Start API Server

```bash
# Start the recommendation API
cd src/api
uvicorn main:app --host 0.0.0.0 --port 8000 --workers 4
```

### 6. Start Monitoring Dashboard

```bash
# Start the monitoring dashboard
cd monitoring
python dashboard.py
```

## API Usage

### 1. Get Recommendations

```bash
# Basic recommendation request
curl -X POST "http://localhost:8000/recommendations" \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user_001",
    "num_recommendations": 10,
    "strategy": "ensemble"
  }'
```

### 2. Record User Interaction

```bash
# Record interaction
curl -X POST "http://localhost:8000/interactions" \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user_001",
    "product_id": "prod_123",
    "interaction_type": "view",
    "device_type": "mobile"
  }'
```

### 3. Get Similar Products

```bash
# Find similar products
curl -X POST "http://localhost:8000/similar-products" \
  -H "Content-Type: application/json" \
  -d '{
    "product_id": "prod_123",
    "num_similar": 5
  }'
```

### 4. Get System Metrics

```bash
# Get performance metrics
curl "http://localhost:8000/metrics"
```

## Monitoring

### 1. Access Dashboard

Open your browser and navigate to:
- **Main Dashboard**: http://localhost:8080
- **API Documentation**: http://localhost:8000/docs

### 2. Key Metrics to Monitor

- **Response Time**: Should be under 500ms for 95% of requests
- **Cache Hit Rate**: Should be above 70%
- **Error Rate**: Should be below 1%
- **Resource Usage**: CPU < 80%, Memory < 85%

### 3. Alert Configuration

Set up alerts for:
- High response times (>1s)
- Low cache hit rates (<50%)
- High error rates (>5%)
- Service failures

## Troubleshooting

### Common Issues

#### 1. Hadoop Services Won't Start
```bash
# Check logs
tail -f $HADOOP_HOME/logs/hadoop-*-namenode-*.log

# Common fixes:
# - Check JAVA_HOME is set correctly
# - Verify HDFS directories exist and have proper permissions
# - Check ports 9000, 9870 are not in use
```

#### 2. Spark Jobs Fail
```bash
# Check Spark UI: http://localhost:4040
# Verify YARN is running
yarn application -list

# Common fixes:
# - Increase executor memory
# - Check Spark configuration
# - Verify input data exists in HDFS
```

#### 3. Kafka Connection Issues
```bash
# Test Kafka connectivity
$KAFKA_HOME/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Common fixes:
# - Check Zookeeper is running
# - Verify Kafka broker configuration
# - Check firewall settings
```

#### 4. Python Dependencies
```bash
# Recreate virtual environment
rm -rf ~/recsys-env
python3.9 -m venv ~/recsys-env
source ~/recsys-env/bin/activate
pip install -r requirements.txt
```

#### 5. Memory Issues
```bash
# Check system resources
free -h
df -h

# Increase swap space if needed
sudo fallocate -l 4G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile
```

### Performance Optimization

#### 1. Spark Tuning
```bash
# Adjust Spark configuration in spark-defaults.conf:
spark.executor.memory=8g
spark.driver.memory=4g
spark.sql.adaptive.enabled=true
```

#### 2. Hadoop Optimization
```bash
# Adjust Hadoop configuration:
dfs.blocksize=268435456  # 256MB blocks
mapreduce.map.memory.mb=4096
mapreduce.reduce.memory.mb=8192
```

#### 3. Kafka Optimization
```bash
# Adjust Kafka configuration:
num.partitions=8
batch.size=32768
compression.type=snappy
```

## Production Deployment

### 1. Security Configuration

- Enable SSL/TLS for all services
- Configure authentication and authorization
- Set up firewall rules
- Use dedicated service accounts

### 2. High Availability

- Configure HDFS HA with multiple NameNodes
- Set up Kafka cluster with multiple brokers
- Use Redis cluster for caching
- Implement load balancing for API

### 3. Backup and Recovery

- Regular HDFS backups
- Database snapshots
- Configuration versioning
- Disaster recovery procedures

### 4. Scaling Considerations

- Horizontal scaling of Spark workers
- Partitioning strategies for Kafka
- Caching layer optimization
- Database sharding if needed

## Support and Maintenance

### 1. Regular Maintenance Tasks

- Daily: Check system health and logs
- Weekly: Update models and retrain if needed
- Monthly: Performance tuning and optimization
- Quarterly: Security updates and patches

### 2. Log Management

- Configure log rotation
- Set up centralized logging
- Monitor error patterns
- Archive old logs

### 3. Model Updates

- Schedule regular model retraining
- A/B test new algorithms
- Monitor model performance
- Rollback procedures for failed deployments

For additional support, refer to the project documentation or create an issue in the repository.
