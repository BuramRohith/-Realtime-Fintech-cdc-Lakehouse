from pyspark.sql import functions as F

ckpt_base = "/Volumes/fintech_lakehouse/bronze/checkpoints"

df_bronze_txns = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{ckpt_base}/schema_txns")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.inferColumnTypes", "true")
    .load("/Volumes/fintech_lakehouse/bronze/landing_txns")
    .withColumn("ingested_at", F.current_timestamp())
)

(
    df_bronze_txns.writeStream
    .format("delta")
    .option("checkpointLocation", f"{ckpt_base}/bronze_txns")
    .trigger(availableNow=True)
    .toTable("fintech_lakehouse.bronze.raw_transactions")
).awaitTermination()
