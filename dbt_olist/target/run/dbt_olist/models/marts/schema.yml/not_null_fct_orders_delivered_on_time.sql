
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select delivered_on_time
from "iceberg"."raw_olist_staging_raw_olist_marts"."fct_orders"
where delivered_on_time is null



  
  
      
    ) dbt_internal_test