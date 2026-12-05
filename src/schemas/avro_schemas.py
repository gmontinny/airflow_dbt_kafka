"""Schemas Avro para todos os tópicos do pipeline Olist."""

ORDERS_SCHEMA = {
    "type": "record", "name": "Order", "namespace": "olist.raw",
    "fields": [
        {"name": "order_id", "type": "string"},
        {"name": "customer_id", "type": ["null", "string"], "default": None},
        {"name": "order_status", "type": ["null", "string"], "default": None},
        {"name": "order_purchase_timestamp", "type": ["null", "string"], "default": None},
        {"name": "order_approved_at", "type": ["null", "string"], "default": None},
        {"name": "order_delivered_carrier_date", "type": ["null", "string"], "default": None},
        {"name": "order_delivered_customer_date", "type": ["null", "string"], "default": None},
        {"name": "order_estimated_delivery_date", "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}

ORDER_ITEMS_SCHEMA = {
    "type": "record", "name": "OrderItem", "namespace": "olist.raw",
    "fields": [
        {"name": "order_id", "type": "string"},
        {"name": "order_item_id", "type": ["null", "string"], "default": None},
        {"name": "product_id", "type": ["null", "string"], "default": None},
        {"name": "seller_id", "type": ["null", "string"], "default": None},
        {"name": "shipping_limit_date", "type": ["null", "string"], "default": None},
        {"name": "price", "type": ["null", "string"], "default": None},
        {"name": "freight_value", "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}

ORDER_PAYMENTS_SCHEMA = {
    "type": "record", "name": "OrderPayment", "namespace": "olist.raw",
    "fields": [
        {"name": "order_id", "type": "string"},
        {"name": "payment_sequential", "type": ["null", "string"], "default": None},
        {"name": "payment_type", "type": ["null", "string"], "default": None},
        {"name": "payment_installments", "type": ["null", "string"], "default": None},
        {"name": "payment_value", "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}

ORDER_REVIEWS_SCHEMA = {
    "type": "record", "name": "OrderReview", "namespace": "olist.raw",
    "fields": [
        {"name": "review_id", "type": "string"},
        {"name": "order_id", "type": ["null", "string"], "default": None},
        {"name": "review_score", "type": ["null", "string"], "default": None},
        {"name": "review_comment_title", "type": ["null", "string"], "default": None},
        {"name": "review_comment_message", "type": ["null", "string"], "default": None},
        {"name": "review_creation_date", "type": ["null", "string"], "default": None},
        {"name": "review_answer_timestamp", "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}

CUSTOMERS_SCHEMA = {
    "type": "record", "name": "Customer", "namespace": "olist.raw",
    "fields": [
        {"name": "customer_id", "type": "string"},
        {"name": "customer_unique_id", "type": ["null", "string"], "default": None},
        {"name": "customer_zip_code_prefix", "type": ["null", "string"], "default": None},
        {"name": "customer_city", "type": ["null", "string"], "default": None},
        {"name": "customer_state", "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}

PRODUCTS_SCHEMA = {
    "type": "record", "name": "Product", "namespace": "olist.raw",
    "fields": [
        {"name": "product_id", "type": "string"},
        {"name": "product_category_name", "type": ["null", "string"], "default": None},
        {"name": "product_name_lenght", "type": ["null", "string"], "default": None},
        {"name": "product_description_lenght", "type": ["null", "string"], "default": None},
        {"name": "product_photos_qty", "type": ["null", "string"], "default": None},
        {"name": "product_weight_g", "type": ["null", "string"], "default": None},
        {"name": "product_length_cm", "type": ["null", "string"], "default": None},
        {"name": "product_height_cm", "type": ["null", "string"], "default": None},
        {"name": "product_width_cm", "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}

SELLERS_SCHEMA = {
    "type": "record", "name": "Seller", "namespace": "olist.raw",
    "fields": [
        {"name": "seller_id", "type": "string"},
        {"name": "seller_zip_code_prefix", "type": ["null", "string"], "default": None},
        {"name": "seller_city", "type": ["null", "string"], "default": None},
        {"name": "seller_state", "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}

GEOLOCATION_SCHEMA = {
    "type": "record", "name": "Geolocation", "namespace": "olist.raw",
    "fields": [
        {"name": "geolocation_zip_code_prefix", "type": "string"},
        {"name": "geolocation_lat", "type": ["null", "string"], "default": None},
        {"name": "geolocation_lng", "type": ["null", "string"], "default": None},
        {"name": "geolocation_city", "type": ["null", "string"], "default": None},
        {"name": "geolocation_state", "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}

CATEGORY_TRANSLATION_SCHEMA = {
    "type": "record", "name": "CategoryTranslation", "namespace": "olist.raw",
    "fields": [
        {"name": "product_category_name", "type": "string"},
        {"name": "product_category_name_english", "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}

DLQ_SCHEMA = {
    "type": "record", "name": "DeadLetterRecord", "namespace": "olist.dlq",
    "fields": [
        {"name": "source_topic", "type": "string"},
        {"name": "source_file", "type": "string"},
        {"name": "partition_key", "type": ["null", "string"], "default": None},
        {"name": "raw_payload", "type": "string"},
        {"name": "error_type", "type": "string"},
        {"name": "error_message", "type": "string"},
        {"name": "failed_at_ms", "type": "long"},
    ],
}

TOPIC_SCHEMAS: dict[str, dict] = {
    "olist.raw.orders": ORDERS_SCHEMA,
    "olist.raw.order_items": ORDER_ITEMS_SCHEMA,
    "olist.raw.order_payments": ORDER_PAYMENTS_SCHEMA,
    "olist.raw.order_reviews": ORDER_REVIEWS_SCHEMA,
    "olist.raw.customers": CUSTOMERS_SCHEMA,
    "olist.raw.products": PRODUCTS_SCHEMA,
    "olist.raw.sellers": SELLERS_SCHEMA,
    "olist.raw.geolocation": GEOLOCATION_SCHEMA,
    "olist.raw.category_translation": CATEGORY_TRANSLATION_SCHEMA,
}
