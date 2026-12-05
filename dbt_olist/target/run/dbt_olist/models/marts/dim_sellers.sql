-- back compat for old kwarg name
  
  
        
            
            
        

        

        merge into "iceberg"."raw_olist_staging_raw_olist_marts"."dim_sellers" as DBT_INTERNAL_DEST
            using "iceberg"."raw_olist_staging_raw_olist_marts"."dim_sellers__dbt_tmp" as DBT_INTERNAL_SOURCE
            on (
                DBT_INTERNAL_SOURCE.seller_id = DBT_INTERNAL_DEST.seller_id
            )

        
        when matched then update set
            "seller_id" = DBT_INTERNAL_SOURCE."seller_id","seller_zip_code_prefix" = DBT_INTERNAL_SOURCE."seller_zip_code_prefix","seller_city" = DBT_INTERNAL_SOURCE."seller_city","seller_state" = DBT_INTERNAL_SOURCE."seller_state","total_orders" = DBT_INTERNAL_SOURCE."total_orders","total_items_sold" = DBT_INTERNAL_SOURCE."total_items_sold","total_revenue" = DBT_INTERNAL_SOURCE."total_revenue","total_freight" = DBT_INTERNAL_SOURCE."total_freight","avg_item_price" = DBT_INTERNAL_SOURCE."avg_item_price","distinct_products" = DBT_INTERNAL_SOURCE."distinct_products","dbt_updated_at" = DBT_INTERNAL_SOURCE."dbt_updated_at"
        

        when not matched then insert
            ("seller_id", "seller_zip_code_prefix", "seller_city", "seller_state", "total_orders", "total_items_sold", "total_revenue", "total_freight", "avg_item_price", "distinct_products", "dbt_updated_at")
        values
            (DBT_INTERNAL_SOURCE."seller_id", DBT_INTERNAL_SOURCE."seller_zip_code_prefix", DBT_INTERNAL_SOURCE."seller_city", DBT_INTERNAL_SOURCE."seller_state", DBT_INTERNAL_SOURCE."total_orders", DBT_INTERNAL_SOURCE."total_items_sold", DBT_INTERNAL_SOURCE."total_revenue", DBT_INTERNAL_SOURCE."total_freight", DBT_INTERNAL_SOURCE."avg_item_price", DBT_INTERNAL_SOURCE."distinct_products", DBT_INTERNAL_SOURCE."dbt_updated_at")

    
