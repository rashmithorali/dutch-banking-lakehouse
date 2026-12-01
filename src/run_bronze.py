import os
import sys

# Ensure src/ is on Python path when running directly from VS Code
#sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))
#sys.path.insert(0, os.path.dirname(__file__))

src_dir = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

from pyspark.sql import SparkSession
from banking_etl.bronze_loader import BronzeAutoLoader
from banking_etl.config import BRONZE_FEEDS, BRONZE_SCHEMA, CATALOG


def main():
    spark = SparkSession.builder.appName("DutchBankingBronzeIngestion").getOrCreate()
    loader = BronzeAutoLoader(spark=spark, catalog=CATALOG, schema=BRONZE_SCHEMA)

    for feed in BRONZE_FEEDS:
        loader.ingest_feed(feed)


if __name__ == "__main__":
    main()