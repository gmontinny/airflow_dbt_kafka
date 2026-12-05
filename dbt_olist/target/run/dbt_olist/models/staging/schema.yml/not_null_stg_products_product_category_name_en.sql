
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select product_category_name_en
from "iceberg"."raw_olist_staging_raw_olist_staging"."stg_products"
where product_category_name_en is null



  
  
      
    ) dbt_internal_test