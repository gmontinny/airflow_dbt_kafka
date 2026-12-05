
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select order_id
from "iceberg"."raw_olist_staging_raw_olist_staging"."stg_order_payments"
where order_id is null



  
  
      
    ) dbt_internal_test