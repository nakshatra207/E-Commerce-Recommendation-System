# Apache Superset Setup

Use Apache Superset for visualization on top of Hive/Snowflake outputs.

## 1) Start Superset

```bash
superset db upgrade
superset fab create-admin
superset init
superset run -p 8088 --with-threads --reload --debugger
```

## 2) Add Data Sources

- Hive connection (for `ecommerce_recommendation` database)
- Snowflake connection (for warehouse analytics table)

## 3) Import Dataset

Run SQL in `superset/recommendation_metrics.sql` to create chart-ready views.

## 4) Suggested Dashboards

- Top products by purchase count
- Category conversion rate
- State-wise revenue heatmap
- Recommendation strategy comparison (CF vs CB vs Hybrid)
