# E-Commerce Recommendation System

Final stack-aligned ecommerce recommendation system using:
- Storage: HDFS
- Data processing engine: Hadoop MapReduce + Apache Spark
- Data ingestion: Apache Kafka
- NoSQL database: MongoDB
- Data processing/query: Apache Hive
- Data warehouse: Snowflake
- ML/analytics: pandas, scikit-learn, TensorFlow
- Visualization: Apache Superset
- Dataset: `Amazon Sale Report.csv`

## Architecture Overview

This system implements recommendation algorithms based on user behavior:
- **Collaborative Filtering** (MapReduce + API strategy)
- **Content-Based Filtering** (Spark + API strategy)
- **Hybrid Recommendations** (weighted blend of collaborative + content-based)
- **Realtime ingestion** via Kafka, persisted into MongoDB

## Technology Stack

- **Big Data Processing**: Hadoop HDFS, MapReduce, Apache Spark
- **Streaming**: Apache Kafka
- **Programming**: Python 3.9+, Java (for MapReduce)
- **API**: FastAPI
- **Data Storage**: HDFS, Parquet files
- **Machine Learning**: MLlib, scikit-learn
- **Monitoring**: Prometheus, Grafana

## Project Structure

```
ecommerce-recommendation-system/
├── data/
│   ├── raw/                 # Raw user interaction data
│   ├── processed/           # Cleaned and processed data
│   └── models/              # Trained recommendation models
├── src/
│   ├── preprocessing/       # Data cleaning and transformation
│   ├── algorithms/          # Recommendation algorithms
│   ├── api/                 # REST API endpoints
│   └── utils/               # Utility functions
├── hadoop/
│   ├── mapreduce/           # MapReduce jobs
│   └── spark/               # Spark applications
├── kafka/                   # Kafka configuration and topics
├── config/                  # Configuration files
├── scripts/                 # Deployment and utility scripts
├── tests/                   # Unit and integration tests
├── docs/                    # Documentation
└── monitoring/              # Monitoring and metrics
```

## Quick Start

### Prerequisites
- Hadoop 3.x
- Apache Spark 3.x
- Python 3.9+
- Apache Kafka
- Java 8+

### Installation

1. Clone the repository and navigate to the project directory
2. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```
3. Set up Hadoop environment (see setup guide)
4. Configure Kafka topics
5. Run the preprocessing pipeline
6. Start the recommendation API

### Use Your Amazon Dataset

If `Amazon Sale Report.csv` is present in the project root, you can convert it into the project schema:

```bash
python src/preprocessing/amazon_sales_adapter.py --input "Amazon Sale Report.csv"
python src/preprocessing/simple_data_cleaner.py
```

This generates `data/raw/*.csv` and `data/processed/*.json` files used by the demo API/dashboard.

### Final Stack Pipeline

Run full pipeline orchestration:

```bash
chmod +x scripts/run_final_stack_pipeline.sh
./scripts/run_final_stack_pipeline.sh
```

What it runs:
1. Convert `Amazon Sale Report.csv` to recommendation raw schema
2. Clean data for modeling
3. Prepare collaborative-filtering input for Hadoop MapReduce
4. Upload data to HDFS
5. Publish interaction events to Kafka
6. Train ML models with pandas + scikit-learn + TensorFlow
7. Provide Hive script for analytics tables
8. Provide Snowflake loader + Superset dashboard SQL

## APIs for Final Recommendations

- `POST /recommendations` with `strategy`:
  - `collaborative`
  - `content_based`
  - `hybrid`
- `GET /recommendations/compare/{user_id}` for side-by-side strategy comparison

### Usage

```bash
# Start Hadoop services
start-all.sh

# Run collaborative filtering
hadoop jar hadoop/mapreduce/collaborative-filtering.jar input/ output/

# Run Spark content-based filtering
spark-submit --master yarn hadoop/spark/content-based.py

# Start API server
uvicorn src.api.main:app --host 0.0.0.0 --port 8000
```

## API Endpoints

- `GET /recommendations/user/{user_id}` - Get recommendations for a user
- `GET /recommendations/product/{product_id}` - Get similar products
- `POST /feedback` - Submit user feedback
- `GET /metrics` - Get system performance metrics

## Data Flow

1. **Data Ingestion**: User interactions collected via Kafka
2. **Preprocessing**: Clean and transform data using Spark
3. **Model Training**: Train recommendation models periodically
4. **Serving**: Serve recommendations via REST API
5. **Feedback Loop**: Collect user feedback for model improvement

## Performance Metrics

- **Accuracy**: Precision@K, Recall@K, MAP
- **Diversity**: Intra-list diversity, coverage
- **Scalability**: Throughput, latency
- **Business Metrics**: CTR, conversion rate

## Monitoring

The system includes comprehensive monitoring:
- Real-time metrics dashboard
- Model performance tracking
- System health monitoring
- Alert configuration

## Contributing

Please read the contributing guidelines and submit pull requests.

## License

MIT License
