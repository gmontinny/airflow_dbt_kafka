
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select total_revenue
from "iceberg"."raw_olist_staging_raw_olist_marts"."dim_sellers"
where total_revenue is null



  
  
      
    ) dbt_internal_test