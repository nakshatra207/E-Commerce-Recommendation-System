#!/bin/bash

# E-Commerce Recommendation System Setup Script
# This script automates the setup process for the recommendation system

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Logging function
log() {
    echo -e "${BLUE}[$(date +'%Y-%m-%d %H:%M:%S')] $1${NC}"
}

error() {
    echo -e "${RED}[ERROR] $1${NC}"
    exit 1
}

success() {
    echo -e "${GREEN}[SUCCESS] $1${NC}"
}

warning() {
    echo -e "${YELLOW}[WARNING] $1${NC}"
}

# Check if running as root
check_root() {
    if [[ $EUID -eq 0 ]]; then
        error "This script should not be run as root. Run as regular user with sudo privileges."
    fi
}

# System requirements check
check_system_requirements() {
    log "Checking system requirements..."
    
    # Check OS
    if [[ ! -f /etc/os-release ]]; then
        error "Cannot determine operating system"
    fi
    
    . /etc/os-release
    log "Operating System: $PRETTY_NAME"
    
    # Check RAM
    TOTAL_RAM=$(free -g | awk '/^Mem:/{print $2}')
    if [[ $TOTAL_RAM -lt 8 ]]; then
        warning "System has less than 8GB RAM. Performance may be limited."
    fi
    
    # Check disk space
    AVAILABLE_SPACE=$(df -BG / | awk 'NR==2 {print $4}' | sed 's/G//')
    if [[ $AVAILABLE_SPACE -lt 100 ]]; then
        error "Insufficient disk space. At least 100GB required."
    fi
    
    success "System requirements check passed"
}

# Install system dependencies
install_system_dependencies() {
    log "Installing system dependencies..."
    
    # Update package list
    sudo apt update
    
    # Install essential packages
    sudo apt install -y \
        curl \
        wget \
        git \
        build-essential \
        openjdk-11-jdk \
        python3.9 \
        python3.9-pip \
        python3.9-venv \
        redis-server \
        unzip \
        software-properties-common \
        apt-transport-https \
        ca-certificates \
        gnupg \
        lsb-release
    
    success "System dependencies installed"
}

# Setup Java environment
setup_java() {
    log "Setting up Java environment..."
    
    # Verify Java installation
    if ! command -v java &> /dev/null; then
        error "Java installation failed"
    fi
    
    JAVA_VERSION=$(java -version 2>&1 | head -n 1 | cut -d'"' -f2)
    log "Java version: $JAVA_VERSION"
    
    # Set JAVA_HOME
    JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))
    echo "export JAVA_HOME=$JAVA_HOME" >> ~/.bashrc
    echo "export PATH=\$PATH:\$JAVA_HOME/bin" >> ~/.bashrc
    
    success "Java environment configured"
}

# Setup Python environment
setup_python() {
    log "Setting up Python environment..."
    
    # Create virtual environment
    if [[ -d ~/recsys-env ]]; then
        warning "Python virtual environment already exists. Removing it."
        rm -rf ~/recsys-env
    fi
    
    python3.9 -m venv ~/recsys-env
    source ~/recsys-env/bin/activate
    
    # Upgrade pip
    pip install --upgrade pip
    
    success "Python environment configured"
}

# Download and install Hadoop
install_hadoop() {
    log "Installing Hadoop..."
    
    HADOOP_VERSION="3.3.4"
    HADOOP_URL="https://downloads.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz"
    
    # Download Hadoop
    cd /tmp
    if [[ ! -f hadoop-${HADOOP_VERSION}.tar.gz ]]; then
        wget $HADOOP_URL
    fi
    
    # Extract and install
    tar -xzf hadoop-${HADOOP_VERSION}.tar.gz
    sudo mv hadoop-${HADOOP_VERSION} /usr/local/hadoop
    
    # Set permissions
    sudo chown -R $USER:$USER /usr/local/hadoop
    
    # Setup environment variables
    echo 'export HADOOP_HOME=/usr/local/hadoop' >> ~/.bashrc
    echo 'export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop' >> ~/.bashrc
    echo 'export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin' >> ~/.bashrc
    echo 'export HADOOP_OPTS="-Djava.library.path=$HADOOP_HOME/lib/native"' >> ~/.bashrc
    
    # Create Hadoop directories
    sudo mkdir -p /data/hadoop/{namenode,datanode}
    sudo chown -R $USER:$USER /data/hadoop
    
    success "Hadoop installed"
}

# Download and install Spark
install_spark() {
    log "Installing Spark..."
    
    SPARK_VERSION="3.4.1"
    SPARK_URL="https://downloads.apache.org/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz"
    
    # Download Spark
    cd /tmp
    if [[ ! -f spark-${SPARK_VERSION}-bin-hadoop3.tgz ]]; then
        wget $SPARK_URL
    fi
    
    # Extract and install
    tar -xzf spark-${SPARK_VERSION}-bin-hadoop3.tgz
    sudo mv spark-${SPARK_VERSION}-bin-hadoop3 /usr/local/spark
    
    # Set permissions
    sudo chown -R $USER:$USER /usr/local/spark
    
    # Setup environment variables
    echo 'export SPARK_HOME=/usr/local/spark' >> ~/.bashrc
    echo 'export PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin' >> ~/.bashrc
    echo 'export PYSPARK_PYTHON=~/recsys-env/bin/python' >> ~/.bashrc
    
    success "Spark installed"
}

# Download and install Kafka
install_kafka() {
    log "Installing Kafka..."
    
    KAFKA_VERSION="2.8.2"
    KAFKA_URL="https://downloads.apache.org/kafka/${KAFKA_VERSION}/kafka_2.12-${KAFKA_VERSION}.tgz"
    
    # Download Kafka
    cd /tmp
    if [[ ! -f kafka_2.12-${KAFKA_VERSION}.tgz ]]; then
        wget $KAFKA_URL
    fi
    
    # Extract and install
    tar -xzf kafka_2.12-${KAFKA_VERSION}.tgz
    sudo mv kafka_2.12-${KAFKA_VERSION} /usr/local/kafka
    
    # Set permissions
    sudo chown -R $USER:$USER /usr/local/kafka
    
    # Setup environment variables
    echo 'export KAFKA_HOME=/usr/local/kafka' >> ~/.bashrc
    echo 'export PATH=$PATH:$KAFKA_HOME/bin' >> ~/.bashrc
    
    # Create Kafka data directory
    sudo mkdir -p /data/kafka
    sudo chown -R $USER:$USER /data/kafka
    
    success "Kafka installed"
}

# Setup Redis
setup_redis() {
    log "Setting up Redis..."
    
    # Start Redis service
    sudo systemctl start redis-server
    sudo systemctl enable redis-server
    
    # Test Redis connection
    if redis-cli ping | grep -q "PONG"; then
        success "Redis is running"
    else
        error "Redis setup failed"
    fi
}

# Clone and setup project
setup_project() {
    log "Setting up project..."
    
    # Navigate to home directory
    cd ~
    
    # Clone project (replace with actual repository URL)
    if [[ ! -d ecommerce-recommendation-system ]]; then
        log "Please clone your project repository manually:"
        log "cd ~ && git clone <your-repository-url>"
        read -p "Press Enter after cloning the repository..."
    fi
    
    cd ecommerce-recommendation-system
    
    # Install Python dependencies
    source ~/recsys-env/bin/activate
    pip install -r requirements.txt
    
    # Create necessary directories
    mkdir -p data/{raw,processed,models}
    mkdir -p logs
    
    # Set permissions
    chmod +x scripts/*.sh
    
    success "Project setup completed"
}

# Configure services
configure_services() {
    log "Configuring services..."
    
    cd ~/ecommerce-recommendation-system
    
    # Copy configuration files
    if [[ -f config/hadoop-site.xml ]]; then
        cp config/hadoop-site.xml $HADOOP_HOME/etc/hadoop/
        log "Hadoop configuration copied"
    fi
    
    if [[ -f config/spark-defaults.conf ]]; then
        cp config/spark-defaults.conf $SPARK_HOME/conf/
        log "Spark configuration copied"
    fi
    
    if [[ -f config/kafka-server.properties ]]; then
        cp config/kafka-server.properties $KAFKA_HOME/config/
        log "Kafka configuration copied"
    fi
    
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
    
    success "Services configured"
}

# Build Java components
build_java_components() {
    log "Building Java components..."
    
    cd ~/ecommerce-recommendation-system/hadoop/mapreduce
    
    # Check if Maven is installed
    if ! command -v mvn &> /dev/null; then
        log "Installing Maven..."
        sudo apt install -y maven
    fi
    
    # Build the project
    mvn clean package -DskipTests
    
    if [[ $? -eq 0 ]]; then
        success "Java components built successfully"
    else
        error "Java build failed"
    fi
    
    cd ~/ecommerce-recommendation-system
}

# Initialize HDFS
initialize_hdfs() {
    log "Initializing HDFS..."
    
    # Format namenode (only if not already formatted)
    if [[ ! -d /data/hadoop/namenode/current ]]; then
        $HADOOP_HOME/bin/hdfs namenode -format -force
    fi
    
    success "HDFS initialized"
}

# Create startup scripts
create_startup_scripts() {
    log "Creating startup scripts..."
    
    # Create start-all-services script
    cat > scripts/start-all-services.sh << 'EOF'
#!/bin/bash

# Start all services for the recommendation system

log() {
    echo "[$(date +'%Y-%m-%d %H:%M:%S')] $1"
}

log "Starting Hadoop services..."
start-dfs.sh
start-yarn.sh

log "Starting Kafka..."
$KAFKA_HOME/bin/zookeeper-server-start.sh -daemon $KAFKA_HOME/config/zookeeper.properties
sleep 5
$KAFKA_HOME/bin/kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties

log "Creating Kafka topics..."
$KAFKA_HOME/bin/kafka-topics.sh --create --topic user-interactions --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1 --if-not-exists
$KAFKA_HOME/bin/kafka-topics.sh --create --topic recommendation-feedback --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1 --if-not-exists

log "All services started successfully"
EOF

    # Create stop-all-services script
    cat > scripts/stop-all-services.sh << 'EOF'
#!/bin/bash

# Stop all services for the recommendation system

log() {
    echo "[$(date +'%Y-%m-%d %H:%M:%S')] $1"
}

log "Stopping Kafka..."
$KAFKA_HOME/bin/kafka-server-stop.sh
$KAFKA_HOME/bin/zookeeper-server-stop.sh

log "Stopping Hadoop services..."
stop-yarn.sh
stop-dfs.sh

log "All services stopped"
EOF

    # Create status-check script
    cat > scripts/check-status.sh << 'EOF'
#!/bin/bash

# Check status of all services

log() {
    echo "[$(date +'%Y-%m-%d %H:%M:%S')] $1"
}

echo "=== Service Status ==="

# Check Hadoop services
echo "Hadoop Services:"
jps | grep -E "(NameNode|DataNode|ResourceManager|NodeManager)"

# Check Kafka
echo -e "\nKafka Processes:"
ps aux | grep -E "(kafka|zookeeper)" | grep -v grep

# Check Redis
echo -e "\nRedis Status:"
systemctl is-active redis-server
redis-cli ping

# Check ports
echo -e "\nPort Status:"
netstat -tlnp | grep -E "(9000|8080|8000|9092|6379|4040)" | sort -n
EOF

    # Make scripts executable
    chmod +x scripts/start-all-services.sh
    chmod +x scripts/stop-all-services.sh
    chmod +x scripts/check-status.sh
    
    success "Startup scripts created"
}

# Main installation function
main() {
    log "Starting E-Commerce Recommendation System setup..."
    
    check_root
    check_system_requirements
    install_system_dependencies
    setup_java
    setup_python
    install_hadoop
    install_spark
    install_kafka
    setup_redis
    setup_project
    configure_services
    build_java_components
    initialize_hdfs
    create_startup_scripts
    
    # Source bashrc to apply environment variables
    source ~/.bashrc
    
    success "Setup completed successfully!"
    echo
    log "Next steps:"
    echo "1. Start all services: ./scripts/start-all-services.sh"
    echo "2. Check service status: ./scripts/check-status.sh"
    echo "3. Run data preprocessing: python src/preprocessing/data_cleaner.py"
    echo "4. Start API server: cd src/api && uvicorn main:app --host 0.0.0.0 --port 8000"
    echo "5. Start dashboard: cd monitoring && python dashboard.py"
    echo
    log "Access points:"
    echo "- API Documentation: http://localhost:8000/docs"
    echo "- Monitoring Dashboard: http://localhost:8080"
    echo "- Spark UI: http://localhost:4040"
    echo "- Hadoop Web UI: http://localhost:9870"
}

# Run main function
main "$@"
