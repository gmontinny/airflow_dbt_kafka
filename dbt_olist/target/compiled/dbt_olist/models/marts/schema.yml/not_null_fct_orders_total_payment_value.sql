
    
    



select total_payment_value
from "iceberg"."raw_olist_staging_raw_olist_marts"."fct_orders"
where total_payment_value is null


