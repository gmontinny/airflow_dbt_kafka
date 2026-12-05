
    
    

select
    customer_unique_id as unique_field,
    count(*) as n_records

from "iceberg"."raw_olist_staging_raw_olist_marts"."dim_customers"
where customer_unique_id is not null
group by customer_unique_id
having count(*) > 1


