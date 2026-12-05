
    
    



select dbt_updated_at
from "iceberg"."raw_olist_staging_raw_olist_marts"."dim_sellers"
where dbt_updated_at is null


