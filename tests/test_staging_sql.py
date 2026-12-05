import re
import sqlite3
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parents[1] / "dbt_olist" / "models" / "staging"


def model_sql(name, pipeline):
    sql = (HERE / f"{name}.sql").read_text(encoding="utf-8")
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    batch, rest = sql.split("{% if var('pipeline', 'streaming') == 'batch' %}", 1)[1].split("{% else %}", 1)
    streaming, final = rest.split("{% endif %}", 1)
    sql = (batch if pipeline == "batch" else streaming) + final
    return re.sub(r"\{\{\s*source\('[^']+',\s*'([^']+)'\)\s*\}\}", r"main.\1", sql)


class StagingSqlTest(unittest.TestCase):
    def test_customer_ids_are_preserved(self):
        for pipeline, table in [("batch", "customers"), ("streaming", "bronze_customers")]:
            with self.subTest(pipeline=pipeline), sqlite3.connect(":memory:") as db:
                db.execute(f"CREATE TABLE {table} (customer_id TEXT, customer_unique_id TEXT, customer_zip_code_prefix TEXT, customer_city TEXT, customer_state TEXT, ingestion_timestamp TEXT, kafka_offset TEXT)")
                db.executemany(f"INSERT INTO {table} VALUES (?, ?, ?, ?, ?, ?, ?)", [
                    ("c1", "person", "1", "Old", "sp", "t1", "1"),
                    ("c1", "person", "1", "New", "sp", "t2", "2"),
                    ("c2", "person", "2", "City", "sp", "t3", "3"),
                ])
                rows = db.execute(model_sql("stg_customers", pipeline)).fetchall()
                self.assertEqual({row[0] for row in rows}, {"c1", "c2"})
                self.assertEqual(len(rows), 2)
                if pipeline == "streaming":
                    self.assertEqual(next(row[3] for row in rows if row[0] == "c1"), "new")

    def test_normalized_translation_does_not_duplicate_products(self):
        for pipeline, products, translations in [("batch", "products", "product_category_name_translation"), ("streaming", "bronze_products", "bronze_category_translation")]:
            with self.subTest(pipeline=pipeline), sqlite3.connect(":memory:") as db:
                db.execute(f"CREATE TABLE {products} (product_id TEXT, product_category_name TEXT, product_name_lenght TEXT, product_description_lenght TEXT, product_photos_qty TEXT, product_weight_g TEXT, product_length_cm TEXT, product_height_cm TEXT, product_width_cm TEXT, ingestion_timestamp TEXT, kafka_offset TEXT)")
                db.execute(f"CREATE TABLE {translations} (product_category_name TEXT, product_category_name_english TEXT, kafka_offset TEXT)")
                db.execute(f"INSERT INTO {products} VALUES ('p1', ' BOOKS ', NULL, NULL, NULL, NULL, NULL, NULL, NULL, 't', '1')")
                db.executemany(f"INSERT INTO {translations} VALUES (?, ?, ?)", [("books", "old", "1"), (" BOOKS ", "new", "2")])
                rows = db.execute(model_sql("stg_products", pipeline)).fetchall()
                self.assertEqual(len(rows), 1)
                if pipeline == "streaming":
                    self.assertEqual(rows[0][2], "new")


if __name__ == "__main__":
    unittest.main()