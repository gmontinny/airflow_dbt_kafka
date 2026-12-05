
    
    

select
    customer_id as unique_field,
    count(*) as n_records

from "iceberg"."raw_olist_staging_raw_olist_staging"."stg_customers"
where customer_id is not null
group by customer_id
having count(*) > 1


