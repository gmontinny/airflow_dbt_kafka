
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select is_delivered
from "iceberg"."raw_olist_staging_raw_olist_staging"."stg_orders"
where is_delivered is null



  
  
      
    ) dbt_internal_test