
  create or replace view
    "iceberg"."raw_olist_staging_raw_olist_staging"."stg_sellers"
  security definer
  as
    



WITH source AS (SELECT * FROM "iceberg"."raw_olist_staging"."bronze_sellers"),
deduped AS (
    SELECT seller_id, seller_zip_code_prefix,
        LOWER(TRIM(seller_city)) AS seller_city, UPPER(TRIM(seller_state)) AS seller_state,
        ingestion_timestamp,
        ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY CAST(kafka_offset AS BIGINT) DESC) AS row_num
    FROM source WHERE seller_id IS NOT NULL
)



SELECT seller_id, seller_zip_code_prefix, seller_city, seller_state, ingestion_timestamp
FROM deduped WHERE row_num = 1
  ;
