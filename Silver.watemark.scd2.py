from pyspark.sql import functions as F
from delta.tables import DeltaTable

ckpt_base = "/Volumes/fintech_lakehouse/bronze/checkpoints"

# 1. Silver Clean Transactions (Watermarking + Deduplication)
df_silver_txns = (
    spark.readStream
    .table("fintech_lakehouse.bronze.raw_transactions")
    .withColumn("txn_ts", F.to_timestamp("txn_timestamp"))
    .filter("txn_id IS NOT NULL AND account_id IS NOT NULL")
    .withWatermark("txn_ts", "5 minutes")
    .dropDuplicates(["txn_id"])
)

(
    df_silver_txns.writeStream
    .format("delta")
    .option("checkpointLocation", f"{ckpt_base}/silver_txns")
    .trigger(availableNow=True)
    .toTable("fintech_lakehouse.silver.clean_transactions")
).awaitTermination()

# 2. Silver Account Dimension (SCD Type 2 via Delta MERGE)
spark.sql("""
CREATE TABLE IF NOT EXISTS fintech_lakehouse.silver.dim_account_scd2 (
    account_id STRING,
    city STRING,
    risk_tier STRING,
    effective_from TIMESTAMP,
    effective_to TIMESTAMP,
    is_current BOOLEAN
) USING DELTA
""")

def upsert_scd2(microBatchDF, batchId):
    if microBatchDF.isEmpty():
        return
    latest_updates = (
        microBatchDF
        .withColumn("updated_ts", F.to_timestamp("updated_at"))
        .orderBy(F.col("updated_ts").desc())
        .dropDuplicates(["account_id"])
    )
    target_table = DeltaTable.forName(spark, "fintech_lakehouse.silver.dim_account_scd2")
    staged_updates = (
        latest_updates.alias("src")
        .join(
            spark.table("fintech_lakehouse.silver.dim_account_scd2").filter("is_current = true").alias("tgt"),
            "account_id",
            "left"
        )
        .filter("tgt.account_id IS NULL OR src.city <> tgt.city OR src.risk_tier <> tgt.risk_tier")
        .selectExpr("src.account_id AS merge_key", "src.*")
    )
    rows_to_insert = staged_updates.selectExpr("NULL AS merge_key", "account_id", "city", "risk_tier", "updated_at", "updated_ts")
    final_staged = staged_updates.unionByName(rows_to_insert)

    (
        target_table.alias("tgt")
        .merge(final_staged.alias("src"), "tgt.account_id = src.merge_key AND tgt.is_current = true")
        .whenMatchedUpdate(set={"effective_to": "src.updated_ts", "is_current": "false"})
        .whenNotMatchedInsert(values={
            "account_id": "src.account_id",
            "city": "src.city",
            "risk_tier": "src.risk_tier",
            "effective_from": "src.updated_ts",
            "effective_to": "TIMESTAMP('9999-12-31 23:59:59')",
            "is_current": "true"
        })
        .execute()
    )

df_bronze_acc = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{ckpt_base}/schema_accounts")
    .load("/Volumes/fintech_lakehouse/bronze/landing_accounts")
)

(
    df_bronze_acc.writeStream
    .foreachBatch(upsert_scd2)
    .option("checkpointLocation", f"{ckpt_base}/silver_accounts_scd2")
    .trigger(availableNow=True)
    .start()
).awaitTermination()
