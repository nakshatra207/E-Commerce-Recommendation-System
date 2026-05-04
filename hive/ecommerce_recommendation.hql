-- Hive DDL/DML for ecommerce recommendation analytics on HDFS data.

CREATE DATABASE IF NOT EXISTS ecommerce_recommendation;
USE ecommerce_recommendation;

CREATE EXTERNAL TABLE IF NOT EXISTS interactions_raw (
  user_id STRING,
  product_id STRING,
  interaction_type STRING,
  rating DOUBLE,
  event_ts STRING,
  session_id STRING,
  device_type STRING,
  price DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/recsys/raw/interactions';

CREATE EXTERNAL TABLE IF NOT EXISTS products_raw (
  product_id STRING,
  category STRING,
  subcategory STRING,
  brand STRING,
  price DOUBLE,
  description STRING,
  features STRING,
  created_at STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/recsys/raw/products';

CREATE TABLE IF NOT EXISTS user_behavior_agg AS
SELECT
  user_id,
  count(*) AS total_events,
  sum(CASE WHEN interaction_type = 'purchase' THEN 1 ELSE 0 END) AS purchases,
  avg(price) AS avg_spend
FROM interactions_raw
GROUP BY user_id;

CREATE TABLE IF NOT EXISTS product_popularity AS
SELECT
  product_id,
  count(*) AS interaction_count,
  sum(CASE WHEN interaction_type = 'purchase' THEN 1 ELSE 0 END) AS purchase_count
FROM interactions_raw
GROUP BY product_id;
