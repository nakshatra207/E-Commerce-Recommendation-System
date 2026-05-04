#!/usr/bin/env bash
set -euo pipefail

echo "=== FINAL E-COMMERCE RECOMMENDATION PIPELINE ==="
echo "Stack: HDFS + MapReduce + Kafka + MongoDB + Hive + Snowflake + Python ML + Superset"

if [[ -d "recsys-env" ]]; then
  # shellcheck disable=SC1091
  source recsys-env/bin/activate
fi

echo "[1/8] Convert Amazon Sale Report -> raw schema"
python src/preprocessing/amazon_sales_adapter.py --input "Amazon Sale Report.csv"

echo "[2/8] Clean and engineer processed datasets"
python src/preprocessing/simple_data_cleaner.py

echo "[3/8] Prepare MapReduce collaborative input"
python hadoop/mapreduce/prepare_mapreduce_input.py

echo "[4/8] Upload curated files to HDFS"
python src/storage/hdfs_uploader.py --input "data/processed/mapreduce_input.csv" --hdfs-dir "/user/recsys/raw/interactions"
python src/storage/hdfs_uploader.py --input "data/raw/products.csv" --hdfs-dir "/user/recsys/raw/products"

echo "[5/8] Publish behavior events to Kafka"
python src/ingestion/kafka_ingest_amazon_sales.py --input "Amazon Sale Report.csv" --topic "user-interactions"

echo "[6/8] Train ML models (pandas + scikit-learn + tensorflow)"
python src/ml/train_behavior_models.py --input "data/processed/user_interactions.csv"

echo "[7/8] Hive layer"
echo "Run manually if Hive is installed:"
echo "  hive -f hive/ecommerce_recommendation.hql"

echo "[8/8] Snowflake + Superset"
echo "Use src/warehouse/snowflake_loader.py to push curated data to Snowflake."
echo "Use superset/README.md to run Superset dashboards."

echo "Pipeline completed."
