
    
    

select
    order_id as unique_field,
    count(*) as n_records

from "iceberg"."raw_olist_staging_raw_olist_staging"."stg_orders"
where order_id is not null
group by order_id
having count(*) > 1


