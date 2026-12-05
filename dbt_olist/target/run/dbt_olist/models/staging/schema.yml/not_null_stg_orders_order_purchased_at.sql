
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select order_purchased_at
from "iceberg"."raw_olist_staging_raw_olist_staging"."stg_orders"
where order_purchased_at is null



  
  
      
    ) dbt_internal_test