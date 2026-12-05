
    
    

select
    seller_id as unique_field,
    count(*) as n_records

from "iceberg"."raw_olist_staging_raw_olist_staging"."stg_sellers"
where seller_id is not null
group by seller_id
having count(*) > 1


