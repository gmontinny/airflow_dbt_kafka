
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select total_payment_value
from "iceberg"."raw_olist_staging_raw_olist_marts"."fct_orders"
where total_payment_value is null



  
  
      
    ) dbt_internal_test