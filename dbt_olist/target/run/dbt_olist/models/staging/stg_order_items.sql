
  create or replace view
    "iceberg"."raw_olist_staging_raw_olist_staging"."stg_order_items"
  security definer
  as
    



WITH source AS (SELECT * FROM "iceberg"."raw_olist_staging"."bronze_order_items"),
deduped AS (
    SELECT order_id, order_item_id, product_id, seller_id,
        TRY_CAST(shipping_limit_date AS TIMESTAMP)                          AS shipping_limit_at,
        CAST(COALESCE(price, '0')         AS DECIMAL(10, 2))                AS price,
        CAST(COALESCE(freight_value, '0') AS DECIMAL(10, 2))                AS freight_value,
        ingestion_timestamp,
        ROW_NUMBER() OVER (
            PARTITION BY order_id, order_item_id ORDER BY CAST(kafka_offset AS BIGINT) DESC
        ) AS row_num
    FROM source WHERE order_id IS NOT NULL AND order_item_id IS NOT NULL AND product_id IS NOT NULL
)



SELECT order_id, CAST(order_item_id AS INTEGER) AS order_item_id, product_id, seller_id,
    shipping_limit_at, price, freight_value,
    CAST(price + freight_value AS DECIMAL(10, 2)) AS total_item_value,
    ingestion_timestamp
FROM deduped WHERE row_num = 1
  ;
