import os
import sys

src_dir = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

from pyspark.sql import SparkSession
from banking_etl.silver_transforms import SilverTransformer
from banking_etl.config import BRONZE_SCHEMA, CATALOG, SILVER_SCHEMA

def main():
    spark = SparkSession.builder.appName("DutchBankingSilverCuration").getOrCreate()
    transformer = SilverTransformer(
        spark=spark,
        catalog=CATALOG,
        bronze_schema=BRONZE_SCHEMA,
        silver_schema=SILVER_SCHEMA,
    )
    transformer.curate_customers()
    transformer.curate_sanctions()
    transformer.curate_transactions()


if __name__ == "__main__":
    main()