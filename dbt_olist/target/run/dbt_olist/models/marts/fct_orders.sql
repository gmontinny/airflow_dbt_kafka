-- back compat for old kwarg name
  
  
        
            
            
        

        

        merge into "iceberg"."raw_olist_staging_raw_olist_marts"."fct_orders" as DBT_INTERNAL_DEST
            using "iceberg"."raw_olist_staging_raw_olist_marts"."fct_orders__dbt_tmp" as DBT_INTERNAL_SOURCE
            on (
                DBT_INTERNAL_SOURCE.order_id = DBT_INTERNAL_DEST.order_id
            )

        
        when matched then update set
            "order_id" = DBT_INTERNAL_SOURCE."order_id","customer_id" = DBT_INTERNAL_SOURCE."customer_id","order_status" = DBT_INTERNAL_SOURCE."order_status","order_purchased_at" = DBT_INTERNAL_SOURCE."order_purchased_at","order_date" = DBT_INTERNAL_SOURCE."order_date","order_approved_at" = DBT_INTERNAL_SOURCE."order_approved_at","order_delivered_customer_at" = DBT_INTERNAL_SOURCE."order_delivered_customer_at","order_estimated_delivery_at" = DBT_INTERNAL_SOURCE."order_estimated_delivery_at","is_delivered" = DBT_INTERNAL_SOURCE."is_delivered","delivery_days" = DBT_INTERNAL_SOURCE."delivery_days","delivered_on_time" = DBT_INTERNAL_SOURCE."delivered_on_time","total_payment_value" = DBT_INTERNAL_SOURCE."total_payment_value","payment_count" = DBT_INTERNAL_SOURCE."payment_count","primary_payment_type" = DBT_INTERNAL_SOURCE."primary_payment_type","max_installments" = DBT_INTERNAL_SOURCE."max_installments","total_items" = DBT_INTERNAL_SOURCE."total_items","distinct_products" = DBT_INTERNAL_SOURCE."distinct_products","distinct_sellers" = DBT_INTERNAL_SOURCE."distinct_sellers","total_items_price" = DBT_INTERNAL_SOURCE."total_items_price","total_freight_value" = DBT_INTERNAL_SOURCE."total_freight_value","total_order_value" = DBT_INTERNAL_SOURCE."total_order_value","dbt_updated_at" = DBT_INTERNAL_SOURCE."dbt_updated_at"
        

        when not matched then insert
            ("order_id", "customer_id", "order_status", "order_purchased_at", "order_date", "order_approved_at", "order_delivered_customer_at", "order_estimated_delivery_at", "is_delivered", "delivery_days", "delivered_on_time", "total_payment_value", "payment_count", "primary_payment_type", "max_installments", "total_items", "distinct_products", "distinct_sellers", "total_items_price", "total_freight_value", "total_order_value", "dbt_updated_at")
        values
            (DBT_INTERNAL_SOURCE."order_id", DBT_INTERNAL_SOURCE."customer_id", DBT_INTERNAL_SOURCE."order_status", DBT_INTERNAL_SOURCE."order_purchased_at", DBT_INTERNAL_SOURCE."order_date", DBT_INTERNAL_SOURCE."order_approved_at", DBT_INTERNAL_SOURCE."order_delivered_customer_at", DBT_INTERNAL_SOURCE."order_estimated_delivery_at", DBT_INTERNAL_SOURCE."is_delivered", DBT_INTERNAL_SOURCE."delivery_days", DBT_INTERNAL_SOURCE."delivered_on_time", DBT_INTERNAL_SOURCE."total_payment_value", DBT_INTERNAL_SOURCE."payment_count", DBT_INTERNAL_SOURCE."primary_payment_type", DBT_INTERNAL_SOURCE."max_installments", DBT_INTERNAL_SOURCE."total_items", DBT_INTERNAL_SOURCE."distinct_products", DBT_INTERNAL_SOURCE."distinct_sellers", DBT_INTERNAL_SOURCE."total_items_price", DBT_INTERNAL_SOURCE."total_freight_value", DBT_INTERNAL_SOURCE."total_order_value", DBT_INTERNAL_SOURCE."dbt_updated_at")

    
