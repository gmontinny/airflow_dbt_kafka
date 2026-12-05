
  create or replace view
    "iceberg"."raw_olist_staging_raw_olist_staging"."stg_customers"
  security definer
  as
    



WITH source AS (SELECT * FROM "iceberg"."raw_olist_staging"."bronze_customers"),
deduped AS (
    SELECT customer_id, customer_unique_id, customer_zip_code_prefix,
        LOWER(TRIM(customer_city)) AS customer_city, UPPER(TRIM(customer_state)) AS customer_state,
        ingestion_timestamp,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id ORDER BY CAST(kafka_offset AS BIGINT) DESC
        ) AS row_num
    FROM source WHERE customer_id IS NOT NULL AND customer_unique_id IS NOT NULL
)



SELECT customer_id, customer_unique_id, customer_zip_code_prefix,
    customer_city, customer_state, ingestion_timestamp
FROM deduped WHERE row_num = 1
  ;
