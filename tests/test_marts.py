import datetime
import sqlite3
import unittest
from pathlib import Path
from types import SimpleNamespace

from jinja2 import Environment


ROOT = Path(__file__).resolve().parents[1] / "dbt_olist" / "models" / "marts"


def render(name, incremental=False, pipeline="batch"):
    template = Environment().from_string((ROOT / name).read_text(encoding="utf-8"))
    return template.render(
        config=lambda **kwargs: "",
        ref=lambda name: name,
        source=lambda schema, name: f"{schema}_{name}",
        var=lambda name, default: pipeline,
        is_incremental=lambda: incremental,
        this="target_orders",
        modules=SimpleNamespace(datetime=datetime),
    )


class MaxBy:
    def __init__(self):
        self.value = None
        self.maximum = None

    def step(self, value, maximum):
        if maximum is not None and (self.maximum is None or maximum > self.maximum):
            self.value, self.maximum = value, maximum

    def finalize(self):
        return self.value


class MartsTests(unittest.TestCase):
    def test_orders_does_not_expire_snapshots_in_post_hook(self):
        configs = []
        template = Environment().from_string((ROOT / "fct_orders.sql").read_text(encoding="utf-8"))
        template.render(
            config=lambda **kwargs: configs.append(kwargs) or "",
            ref=lambda name: name,
            this="target_orders",
            modules=SimpleNamespace(datetime=datetime),
        )
        hooks = configs[0].get("post_hook", [])
        self.assertFalse(any("expire_snapshots" in hook.lower() for hook in hooks))
        self.assertTrue(any("optimize" in hook.lower() for hook in hooks))

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.create_aggregate("max_by", 2, MaxBy)
        self.db.create_function("date_diff", 3, lambda *args: 0)
        self.db.executescript("""
            CREATE TABLE stg_orders (order_id, customer_id, order_status, order_purchased_at,
                order_date, order_approved_at, order_delivered_customer_at,
                order_estimated_delivery_at, is_delivered, delivery_days, ingestion_timestamp);
            CREATE TABLE stg_order_payments (order_id, payment_sequential, payment_type,
                payment_value, payment_installments);
            CREATE TABLE stg_order_items (order_id, product_id, seller_id, price,
                freight_value, total_item_value);
            CREATE TABLE stg_customers (customer_id, customer_unique_id, customer_zip_code_prefix,
                customer_city, customer_state);
            CREATE TABLE raw_olist_customers (customer_id, customer_unique_id);
            CREATE TABLE iceberg_bronze_bronze_customers (customer_id, customer_unique_id, kafka_offset);
            CREATE TABLE fct_orders (order_id, customer_id, total_payment_value,
                order_purchased_at, is_delivered, order_status);
        """)

    def tearDown(self):
        self.db.close()

    def test_incremental_recalculates_orders_with_null_ingestion_and_late_details(self):
        self.db.executescript("""
            INSERT INTO stg_orders VALUES ('o1', 'c1', 'delivered', '2020-01-01',
                '2020-01-01', NULL, NULL, NULL, 1, NULL, NULL);
            INSERT INTO stg_order_payments VALUES ('o1', 1, 'credit_card', 12, 1);
            INSERT INTO stg_order_items VALUES ('o1', 'p1', 's1', 10, 2, 12);
        """)
        sql = render("fct_orders.sql", incremental=True)
        self.assertNotIn("ingestion_timestamp", sql)
        row = self.db.execute(sql).fetchone()
        self.assertIsNotNone(row)
        self.assertEqual(row[11], 12)
        self.assertEqual(row[15], 1)

    def test_customer_metrics_include_all_customer_ids(self):
        self.db.executescript("""
            INSERT INTO stg_customers VALUES ('c1', 'u1', '123', 'city', 'SP'),
                ('c2', 'u1', '456', 'other', 'SP');
            INSERT INTO raw_olist_customers VALUES ('c1', 'u1'), ('c2', 'u1'), ('c2', 'u1');
            INSERT INTO iceberg_bronze_bronze_customers VALUES ('c1', 'u1', 1), ('c2', 'u1', 2), ('c2', 'u1', 3);
            INSERT INTO fct_orders VALUES ('o1', 'c1', 10, '2020-01-01', 1, 'delivered'),
                ('o2', 'c2', 20, '2020-02-01', 0, 'canceled');
        """)
        for pipeline in ("batch", "streaming"):
            with self.subTest(pipeline=pipeline):
                rows = self.db.execute(render("dim_customers.sql", pipeline=pipeline)).fetchall()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0][5:10], (2, 30, 15, 1, 1))


if __name__ == "__main__":
    unittest.main()