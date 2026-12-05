-- back compat for old kwarg name
  
  
        
            
            
        

        

        merge into "iceberg"."raw_olist_staging_raw_olist_marts"."dim_customers" as DBT_INTERNAL_DEST
            using "iceberg"."raw_olist_staging_raw_olist_marts"."dim_customers__dbt_tmp" as DBT_INTERNAL_SOURCE
            on (
                DBT_INTERNAL_SOURCE.customer_unique_id = DBT_INTERNAL_DEST.customer_unique_id
            )

        
        when matched then update set
            "customer_unique_id" = DBT_INTERNAL_SOURCE."customer_unique_id","customer_id" = DBT_INTERNAL_SOURCE."customer_id","customer_zip_code_prefix" = DBT_INTERNAL_SOURCE."customer_zip_code_prefix","customer_city" = DBT_INTERNAL_SOURCE."customer_city","customer_state" = DBT_INTERNAL_SOURCE."customer_state","total_orders" = DBT_INTERNAL_SOURCE."total_orders","lifetime_value" = DBT_INTERNAL_SOURCE."lifetime_value","avg_order_value" = DBT_INTERNAL_SOURCE."avg_order_value","delivered_orders" = DBT_INTERNAL_SOURCE."delivered_orders","canceled_orders" = DBT_INTERNAL_SOURCE."canceled_orders","first_order_at" = DBT_INTERNAL_SOURCE."first_order_at","last_order_at" = DBT_INTERNAL_SOURCE."last_order_at","days_since_last_order" = DBT_INTERNAL_SOURCE."days_since_last_order","dbt_updated_at" = DBT_INTERNAL_SOURCE."dbt_updated_at"
        

        when not matched then insert
            ("customer_unique_id", "customer_id", "customer_zip_code_prefix", "customer_city", "customer_state", "total_orders", "lifetime_value", "avg_order_value", "delivered_orders", "canceled_orders", "first_order_at", "last_order_at", "days_since_last_order", "dbt_updated_at")
        values
            (DBT_INTERNAL_SOURCE."customer_unique_id", DBT_INTERNAL_SOURCE."customer_id", DBT_INTERNAL_SOURCE."customer_zip_code_prefix", DBT_INTERNAL_SOURCE."customer_city", DBT_INTERNAL_SOURCE."customer_state", DBT_INTERNAL_SOURCE."total_orders", DBT_INTERNAL_SOURCE."lifetime_value", DBT_INTERNAL_SOURCE."avg_order_value", DBT_INTERNAL_SOURCE."delivered_orders", DBT_INTERNAL_SOURCE."canceled_orders", DBT_INTERNAL_SOURCE."first_order_at", DBT_INTERNAL_SOURCE."last_order_at", DBT_INTERNAL_SOURCE."days_since_last_order", DBT_INTERNAL_SOURCE."dbt_updated_at")

    
