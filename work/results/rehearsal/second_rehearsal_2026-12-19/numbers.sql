SELECT 'events' AS table_name, count(*) AS rows_, CAST(NULL AS DOUBLE) AS measure FROM lake.curated.events
UNION ALL SELECT 'order_lines', count(*), round(sum(discount_ghs),2) FROM lake.curated.order_lines
UNION ALL SELECT 'promotion_performance (74 promotions): total retail revenue', count(*), round(sum(retail_revenue_ghs),2) FROM lake.marts.promotion_performance
UNION ALL SELECT 'FS2603A retail revenue', 1, retail_revenue_ghs FROM lake.marts.promotion_performance WHERE promo_code = 'FS2603A';
