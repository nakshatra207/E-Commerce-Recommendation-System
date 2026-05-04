-- Use this query set in Superset SQL Lab.

SELECT
  product_id,
  SUM(CASE WHEN interaction_type = 'purchase' THEN 1 ELSE 0 END) AS purchases,
  COUNT(*) AS total_interactions
FROM interactions_raw
GROUP BY product_id
ORDER BY purchases DESC
LIMIT 50;

SELECT
  p.category,
  SUM(CASE WHEN i.interaction_type = 'purchase' THEN 1 ELSE 0 END) AS purchases,
  COUNT(*) AS events,
  SUM(CASE WHEN i.interaction_type = 'purchase' THEN 1 ELSE 0 END) / COUNT(*) AS conversion_rate
FROM interactions_raw i
JOIN products_raw p ON i.product_id = p.product_id
GROUP BY p.category
ORDER BY conversion_rate DESC;
