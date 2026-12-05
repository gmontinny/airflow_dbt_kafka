
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select customer_state
from "iceberg"."raw_olist_staging_raw_olist_staging"."stg_customers"
where customer_state is null



  
  
      
    ) dbt_internal_test