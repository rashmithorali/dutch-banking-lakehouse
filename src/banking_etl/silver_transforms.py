from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    current_timestamp,
    get_json_object,
    lag,
    lead,
    lit,
    max as spark_max,
    regexp_replace,
    row_number,
    sha2,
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

    def _splice_late_arriving_scd2(self, late_df: DataFrame, delta_target: DeltaTable, natural_key: str) -> None:
        """
        Inserts out-of-order historical records into the middle of an existing SCD Type 2 timeline:
        - Locates the enclosing historical version (target.effective_from <= src.effective_from < target.effective_to).
        - Skips no-op records whose _row_hash matches the enclosing slice.
        - Splits the enclosing slice's effective_to at src.effective_from and inserts the late version with is_current = false.
        """
        if late_df.isEmpty():
            return

        enclosing_slices = (
            delta_target.toDF()
            .select(
                col("customer_sk").alias("_slice_sk"),
                col(natural_key).alias("_slice_key"),
                col("_row_hash").alias("_slice_hash"),
                col("effective_from").alias("_slice_from"),
                col("effective_to").alias("_slice_to"),
            )
        )

        # Match each late record to the exact historical slice it falls inside
        matched_late = (
            late_df.alias("src")
            .join(
                enclosing_slices.alias("slc"),
                (col(f"src.{natural_key}") == col("slc._slice_key"))
                & (col("src.effective_from") >= col("slc._slice_from"))
                & (col("src.effective_from") < col("slc._slice_to")),
                "inner",
            )
            .filter(col("src._row_hash") != col("slc._slice_hash"))
        )

        if matched_late.isEmpty():
            return

        # Chain multiple late records that land inside the same enclosing slice
        slice_window = Window.partitionBy("_slice_sk").orderBy(col("effective_from").asc())
        next_late_ts = lead(col("effective_from")).over(slice_window)

        spliced_records = (
            matched_late.withColumn("effective_to", coalesce(next_late_ts, col("_slice_to")))
            .withColumn("is_current", lit(False))
            .withColumn("_splice_rank", row_number().over(slice_window))
        )

        # Role A: Earliest late record in a slice updates the enclosing slice's effective_to
        rows_to_split_slice = (
            spliced_records.filter(col("_splice_rank") == 1)
            .select(*late_df.columns, col("_slice_sk").alias("_merge_sk"))
        )

        # Role B: All late records get inserted as historical (is_current = false) rows
        rows_to_insert_late = (
            spliced_records.select(*late_df.columns)
            .withColumn("_merge_sk", lit(None).cast("string"))
        )

        staged_splice = rows_to_split_slice.unionByName(rows_to_insert_late)
        insert_cols = {c: f"source.{c}" for c in late_df.columns}

        (
            delta_target.alias("target")
            .merge(staged_splice.alias("source"), "target.customer_sk = source._merge_sk")
            .withSchemaEvolution()
            .whenMatchedUpdate(
                set={
                    "effective_to": "source.effective_from",
                    "_silver_updated_at": "source._silver_updated_at",
                }
            )
            .whenNotMatchedInsert(
                condition="source._merge_sk IS NULL",
                values=insert_cols,
            )
            .execute()
        )

    def _merge_scd_type_2(self, source_df: DataFrame, target_table: str, natural_key: str) -> None:
        """
        Applies SCD Type 2 history tracking with:
        1. Out-of-order late-arriving timeline splicing (_splice_late_arriving_scd2).
        2. Atomic MERGE for on-time inserts/updates (I/U) and soft-closing hard deletes (op_type = 'D').
        """
        if source_df.isEmpty():
            return

        high_end_ts = to_timestamp(lit("9999-12-31 23:59:59"))

        # 1. Chain versions within the same batch
        asc_window = Window.partitionBy(natural_key).orderBy(col("updated_at").asc(), col("_ingested_at").asc())
        next_effective_from = lead(col("updated_at")).over(asc_window)

        prepared_df = (
            source_df.withColumn(
                "customer_sk",
                sha2(concat_ws("||", col(natural_key).cast("string"), col("updated_at").cast("string")), 256),
            )
            .withColumn("effective_from", col("updated_at"))
            .withColumn("effective_to", coalesce(next_effective_from, high_end_ts))
            # A delete event is never an active current row
            .withColumn("is_current", next_effective_from.isNull() & (~col("is_deleted")))
        )

        if not self.spark.catalog.tableExists(target_table):
            # On initial load, do not insert pure delete rows as active records
            prepared_df.filter(~col("is_deleted")).write.format("delta").mode("overwrite").saveAsTable(target_table)
            return

        delta_target = DeltaTable.forName(self.spark, target_table)
        target_current_df = (
            delta_target.toDF()
            .filter(col("is_current") == lit(True))
            .select(
                col(natural_key).alias("_target_key"),
                col("_row_hash").alias("_target_hash"),
                col("effective_from").alias("_target_effective_from"),
            )
        )

        # 2. Split prepared_df into late-arriving historical rows vs. current/newer rows
        classified_df = (
            prepared_df.alias("src")
            .join(target_current_df.alias("tgt"), col(f"src.{natural_key}") == col("tgt._target_key"), "left")
        )

        late_arriving_df = (
            classified_df.filter(
                col("tgt._target_key").isNotNull()
                & (col("src.effective_from") < col("tgt._target_effective_from"))
                & (~col("src.is_deleted"))  # Skip splicing late deletes into active history
            )
            .select("src.*")
            .withColumn("is_current", lit(False))
        )

        # Handle out-of-order historical backfills first
        self._splice_late_arriving_scd2(late_arriving_df, delta_target, natural_key)

        # 3. Process chronological (on-time / newer) rows
        on_time_df = (
            classified_df.filter(
                col("tgt._target_key").isNull()
                | (col("src.effective_from") >= col("tgt._target_effective_from"))
            )
            .select("src.*")
        )

        if on_time_df.isEmpty():
            return

        # Re-chain intervals among remaining on-time rows in case a late row was separated out
        on_time_window = Window.partitionBy(natural_key).orderBy(col("effective_from").asc(), col("_ingested_at").asc())
        next_on_time_from = lead(col("effective_from")).over(on_time_window)

        on_time_prepared_df = (
            on_time_df.withColumn("effective_to", coalesce(next_on_time_from, high_end_ts))
            .withColumn("is_current", next_on_time_from.isNull() & (~col("is_deleted")))
            .withColumn("_batch_seq", row_number().over(on_time_window))
        )

        # Keep brand-new keys, changed hashes, OR delete events for existing active customers
        earliest_in_batch = on_time_prepared_df.filter(col("_batch_seq") == 1)
        valid_customers = (
            earliest_in_batch.alias("src")
            .join(target_current_df.alias("tgt"), col(f"src.{natural_key}") == col("tgt._target_key"), "left")
            .filter(
                (col("tgt._target_key").isNull() & (~col("src.is_deleted")))
                | (
                    col("tgt._target_key").isNotNull()
                    & ((col("src._row_hash") != col("tgt._target_hash")) | col("src.is_deleted"))
                )
            )
            .select(
                col(f"src.{natural_key}").alias("_valid_key"),
                col("tgt._target_key").isNotNull().alias("_exists_in_target"),
            )
        )

        valid_batch_rows = on_time_prepared_df.join(
            valid_customers, col(natural_key) == col("_valid_key"), "inner"
        )

        # Role A: Earliest row of an existing customer expires the old Silver active row (includes 'D' deletes)
        rows_to_expire = (
            valid_batch_rows.filter((col("_batch_seq") == 1) & col("_exists_in_target"))
            .withColumn("_merge_key", col(natural_key))
        )

        # Role B: Only non-delete ('I'/'U') rows get inserted as new SCD2 versions
        rows_to_insert = (
            valid_batch_rows.filter(~col("is_deleted"))
            .withColumn("_merge_key", lit(None).cast(source_df.schema[natural_key].dataType))
        )

        drop_helper_cols = ["_batch_seq", "_valid_key", "_exists_in_target"]
        staged_updates = rows_to_expire.unionByName(rows_to_insert).drop(*drop_helper_cols)

        if staged_updates.isEmpty():
            return

        insert_cols = {c: f"source.{c}" for c in prepared_df.columns}

        (
            delta_target.alias("target")
            .merge(
                staged_updates.alias("source"),
                f"target.{natural_key} = source._merge_key AND target.is_current = true",
            )
            .withSchemaEvolution()
            .whenMatchedUpdate(
                set={
                    "effective_to": "source.effective_from",
                    "is_current": "false",
                    "is_deleted": "source.is_deleted",
                    "_silver_updated_at": "source._silver_updated_at",
                }
            )
            .whenNotMatchedInsert(
                condition="source._merge_key IS NULL",
                values=insert_cols,
            )
            .execute()
        )

    def curate_customers(self) -> None:
        """Incremental SCD Type 2 batch curation for customers_clean (natural key: customer_id)."""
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

        # 3. Clean, normalize op_type -> is_deleted, and deduplicate identical (customer_id, updated_at) snapshots
        dedup_window = Window.partitionBy("customer_id", "updated_at").orderBy(col("_ingested_at").desc())
        cleaned_base_df = (
            incremental_df.filter(col("_rescued_data").isNull() & col("customer_id").isNotNull())
            .withColumn("iban", upper(trim(col("iban"))))
            .withColumn("op_type", upper(trim(coalesce(col("op_type"), lit("U")))))
            .withColumn("is_deleted", col("op_type").isin("D", "DELETE"))
            .withColumn("updated_at", to_timestamp(col("updated_at")))
            .withColumn("_rn", row_number().over(dedup_window))
            .filter(col("_rn") == 1)
            .drop("_rn", "_rescued_data", "_source_file")
        )

        # 4. Compute deterministic SHA-256 hash & drop consecutive intra-batch no-op updates
        excluded_hash_cols = {"customer_id", "updated_at", "op_type", "_ingested_at", "_silver_updated_at"}
        tracked_cols = [
            coalesce(col(c).cast("string"), lit("__NULL__"))
            for c in sorted(cleaned_base_df.columns)
            if c not in excluded_hash_cols
        ]

        hashed_df = cleaned_base_df.withColumn("_row_hash", sha2(concat_ws("||", *tracked_cols), 256))

        change_window = Window.partitionBy("customer_id").orderBy(
            col("updated_at").asc(), col("_ingested_at").asc()
        )
        clean_df = (
            hashed_df.withColumn("_prev_row_hash", lag(col("_row_hash")).over(change_window))
            .filter(col("_prev_row_hash").isNull() | (col("_row_hash") != col("_prev_row_hash")))
            .drop("_prev_row_hash")
            .withColumn("_silver_updated_at", current_timestamp())
        )

        # 5. Execute SCD Type 2 merge into customers_clean
        self._merge_scd_type_2(clean_df, target_table, natural_key="customer_id")
        print(f"Completed incremental SCD Type 2 Silver merge -> {target_table}")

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
        #if "device_os" not in incremental_df.columns:
         #   incremental_df = incremental_df.withColumn("device_os", lit(None).cast("string"))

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