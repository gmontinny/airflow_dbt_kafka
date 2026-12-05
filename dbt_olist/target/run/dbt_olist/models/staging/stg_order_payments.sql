
  create or replace view
    "iceberg"."raw_olist_staging_raw_olist_staging"."stg_order_payments"
  security definer
  as
    



WITH source AS (SELECT * FROM "iceberg"."raw_olist_staging"."bronze_order_payments"),
deduped AS (
    SELECT order_id, payment_sequential,
        LOWER(TRIM(payment_type)) AS payment_type,
        CAST(COALESCE(payment_installments, '1') AS INTEGER) AS payment_installments,
        CAST(COALESCE(payment_value, '0') AS DECIMAL(10, 2)) AS payment_value,
        ingestion_timestamp,
        ROW_NUMBER() OVER (
            PARTITION BY order_id, payment_sequential ORDER BY CAST(kafka_offset AS BIGINT) DESC
        ) AS row_num
    FROM source WHERE order_id IS NOT NULL AND payment_sequential IS NOT NULL
)



SELECT order_id, CAST(payment_sequential AS INTEGER) AS payment_sequential,
    payment_type, payment_installments, payment_value, ingestion_timestamp
FROM deduped WHERE row_num = 1
  ;
