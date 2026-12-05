
    
    



select dbt_updated_at
from "iceberg"."raw_olist_staging_raw_olist_marts"."fct_orders"
where dbt_updated_at is null


