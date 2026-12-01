from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    get_json_object,
    lit,
    max as spark_max,
    regexp_replace,
    row_number,
    to_timestamp,
    trim,
    upper,
)


class SilverTransformer:
    def __init__(self, spark: SparkSession, catalog: str, bronze_schema: str, silver_schema: str):
        self.spark = spark
        self.catalog = catalog
        self.bronze_schema = bronze_schema
        self.silver_schema = silver_schema

    def _get_high_watermark(self, target_table: str, watermark_col: str = "_ingested_at"):
        """Reads the latest processed watermark timestamp from the target Silver table."""
        if not self.spark.catalog.tableExists(target_table):
            return None
        return self.spark.table(target_table).agg(spark_max(col(watermark_col))).collect()[0][0]

    def _route_quarantine(self, df: DataFrame, quarantine_table: str) -> None:
        """Routes rows with _rescued_data or missing primary keys into a quarantine table."""
        bad_rows = df.filter(col("_rescued_data").isNotNull())
        if not bad_rows.isEmpty():
            (
                bad_rows.withColumn("quarantined_at", current_timestamp())
                .write.mode("append")
                .option("mergeSchema", "true")
                .saveAsTable(quarantine_table)
            )

    def _merge_to_target(self, source_df: DataFrame, target_table: str, merge_key: str) -> None:
        """Creates target table on first run or executes Delta MERGE (update all / insert all)."""
        if source_df.isEmpty():
            return

        if not self.spark.catalog.tableExists(target_table):
            source_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
            return

        delta_target = DeltaTable.forName(self.spark, target_table)
        (
            delta_target.alias("target")
            .merge(source_df.alias("source"), f"target.{merge_key} = source.{merge_key}")
            .withSchemaEvolution()
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def curate_customers(self) -> None:
        """Incremental batch curation for customers_clean (grain: customer_id)."""
        source_table = f"{self.catalog}.{self.bronze_schema}.customers_raw"
        target_table = f"{self.catalog}.{self.silver_schema}.customers_clean"
        quarantine_table = f"{self.catalog}.{self.silver_schema}.quarantine_customers"

        # 1. Read only Bronze rows newer than current Silver watermark
        last_watermark = self._get_high_watermark(target_table, watermark_col="_ingested_at")
        raw_df = self.spark.table(source_table)
        incremental_df = raw_df.filter(col("_ingested_at") > lit(last_watermark)) if last_watermark else raw_df

        if incremental_df.isEmpty():
            print("No new customer rows to process.")
            return

        # 2. Quarantine rescued/corrupt rows
        self._route_quarantine(incremental_df, quarantine_table)

        # 3. Clean & deduplicate to grain (customer_id), keeping latest updated_at
        grain_window = Window.partitionBy("customer_id").orderBy(
            col("updated_at").desc(), col("_ingested_at").desc()
        )
        clean_df = (
            incremental_df.filter(col("_rescued_data").isNull() & col("customer_id").isNotNull())
            .withColumn("iban", upper(trim(col("iban"))))
            .withColumn("updated_at", to_timestamp(col("updated_at")))
            .withColumn("_rn", row_number().over(grain_window))
            .filter(col("_rn") == 1)
            .drop("_rn", "_rescued_data", "_source_file")
            .withColumn("_silver_updated_at", current_timestamp())
        )

        # 4. Merge into customers_clean
        self._merge_to_target(clean_df, target_table, merge_key="customer_id")
        print(f"Completed incremental Silver merge -> {target_table}")

    def curate_sanctions(self) -> None:
        """Incremental batch curation for sanctions_clean (grain: flagged_iban) with rescued risk_score recovery."""
        source_table = f"{self.catalog}.{self.bronze_schema}.sanctions_raw"
        target_table = f"{self.catalog}.{self.silver_schema}.sanctions_clean"

        last_watermark = self._get_high_watermark(target_table, watermark_col="_ingested_at")
        raw_df = self.spark.table(source_table)
        incremental_df = raw_df.filter(col("_ingested_at") > lit(last_watermark)) if last_watermark else raw_df

        if incremental_df.isEmpty():
            print("No new sanctions rows to process.")
            return

        # Recover comma-formatted or type-mismatched risk_score from _rescued_data before dropping metadata
        rescued_risk = regexp_replace(get_json_object(col("_rescued_data"), "$.risk_score"), ",", "").cast("int")

        grain_window = Window.partitionBy("flagged_iban").orderBy(col("_ingested_at").desc())
        clean_df = (
            incremental_df.filter(col("flagged_iban").isNotNull())
            .withColumn("flagged_iban", upper(trim(col("flagged_iban"))))
            .withColumn("risk_score", coalesce(col("risk_score").cast("int"), rescued_risk))
            .withColumn("_rn", row_number().over(grain_window))
            .filter(col("_rn") == 1)
            .drop("_rn", "_rescued_data", "_source_file")
            .withColumn("_silver_updated_at", current_timestamp())
        )

        self._merge_to_target(clean_df, target_table, merge_key="flagged_iban")
        print(f"Completed incremental Silver merge -> {target_table}")

    def curate_transactions(self) -> None:
        """Incremental batch curation for transactions_clean (grain: tx_id) using _ingested_at watermark."""
        source_table = f"{self.catalog}.{self.bronze_schema}.transactions_raw"
        target_table = f"{self.catalog}.{self.silver_schema}.transactions_clean"
        quarantine_table = f"{self.catalog}.{self.silver_schema}.quarantine_transactions"

        # 1. Read only Bronze rows ingested after the target table's max _ingested_at watermark
        last_watermark = self._get_high_watermark(target_table, watermark_col="_ingested_at")
        raw_df = self.spark.table(source_table)
        incremental_df = raw_df.filter(col("_ingested_at") > lit(last_watermark)) if last_watermark else raw_df

        if incremental_df.isEmpty():
            print("No new transaction rows to process.")
            return

        # 2. Route corrupt/rescued rows (e.g. TX-2-CORRUPT) to quarantine
        self._route_quarantine(incremental_df, quarantine_table)

        # 3. Clean, normalize schema evolution column, and deduplicate on grain (tx_id)
        if "device_os" not in incremental_df.columns:
            incremental_df = incremental_df.withColumn("device_os", lit(None).cast("string"))

        grain_window = Window.partitionBy("tx_id").orderBy(
            col("event_timestamp").desc(), col("_ingested_at").desc()
        )
        clean_df = (
            incremental_df.filter(col("_rescued_data").isNull() & col("tx_id").isNotNull())
            .withColumn("iban", upper(trim(col("iban"))))
            .withColumn("counterparty_iban", upper(trim(col("counterparty_iban"))))
            .withColumn("event_timestamp", to_timestamp(col("event_timestamp")))
            .withColumn("ingestion_timestamp", to_timestamp(col("ingestion_timestamp")))
            .withColumn("_rn", row_number().over(grain_window))
            .filter(col("_rn") == 1)
            .drop("_rn", "_rescued_data", "_source_file")
            .withColumn("_silver_updated_at", current_timestamp())
        )

        # 4. Merge into transactions_clean (when matched update all, when not matched insert all)
        self._merge_to_target(clean_df, target_table, merge_key="tx_id")
        print(f"Completed incremental Silver merge -> {target_table}")