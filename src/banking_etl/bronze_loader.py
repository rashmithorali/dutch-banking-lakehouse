from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from banking_etl.config import FeedConfig, VOLUME_BASE


class BronzeAutoLoader:
    def __init__(self, spark: SparkSession, catalog: str, schema: str):
        self.spark = spark
        self.catalog = catalog
        self.schema = schema

    def ingest_feed(self, feed: FeedConfig) -> None:
        target_table = f"{self.catalog}.{self.schema}.{feed.table_name}"
        source_path = f"{VOLUME_BASE}/{feed.source_subdir}"
        checkpoint_path = f"{VOLUME_BASE}/_checkpoints/{feed.table_name}"
        schema_loc = f"{VOLUME_BASE}/_schemas/{feed.table_name}"

        reader = (
            self.spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", feed.file_format)
            .option("cloudFiles.schemaLocation", schema_loc)
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("rescuedDataColumn", "_rescued_data")
        )

        if feed.schema_hints:
            reader = reader.option("cloudFiles.schemaHints", feed.schema_hints)

        if feed.format_options:
            for key, value in feed.format_options.items():
                reader = reader.option(key, value)

        df = (
            reader.load(source_path)
            .withColumn("_ingested_at", current_timestamp())
            .withColumn("_source_file", col("_metadata.file_path"))  
        )

        query = (
            df.writeStream.option("checkpointLocation", checkpoint_path)
            .option("mergeSchema", "true")
            .trigger(availableNow=True)
            .toTable(target_table)
        )
        query.awaitTermination()
        print(f"Completed Bronze ingestion -> {target_table}")