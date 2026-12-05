import unittest
from pathlib import Path


class SparkHiveCatalogTest(unittest.TestCase):
    def test_session_catalog_uses_shared_hive_metastore(self):
        config_path = Path(__file__).resolve().parents[1] / "spark-connect" / "conf" / "spark-defaults.conf"
        settings = {}
        for line in config_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                key, value = line.split("=", 1)
                settings[key.strip()] = value.strip()

        self.assertEqual(settings.get("spark.sql.catalogImplementation"), "hive")
        self.assertEqual(settings["spark.sql.catalog.spark_catalog.type"], "hive")
        self.assertEqual(settings["spark.hadoop.hive.metastore.uris"], settings["spark.sql.catalog.spark_catalog.uri"])


if __name__ == "__main__":
    unittest.main()