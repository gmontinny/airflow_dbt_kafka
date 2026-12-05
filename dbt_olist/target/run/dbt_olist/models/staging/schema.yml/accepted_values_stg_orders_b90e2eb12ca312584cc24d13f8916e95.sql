
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

with all_values as (

    select
        order_status as value_field,
        count(*) as n_records

    from "iceberg"."raw_olist_staging_raw_olist_staging"."stg_orders"
    group by order_status

)

select *
from all_values
where value_field not in (
    'delivered','shipped','canceled','invoiced','processing','created','approved','unavailable'
)



  
  
      
    ) dbt_internal_test