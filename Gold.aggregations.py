from pyspark.sql import functions as F

ckpt_base = "/Volumes/fintech_lakehouse/bronze/checkpoints"

df_gold_metrics = (
    spark.readStream
    .table("fintech_lakehouse.silver.clean_transactions")
    .withWatermark("txn_ts", "5 minutes")
    .groupBy(
        F.window("txn_ts", "5 minutes").alias("time_window"),
        "merchant_category",
        "status"
    )
    .agg(
        F.count("txn_id").alias("txn_count"),
        F.approx_count_distinct("account_id").alias("active_accounts"),
        F.round(F.sum("amount"), 2).alias("total_amount")
    )
    .select(
        F.col("time_window.start").alias("window_start"),
        F.col("time_window.end").alias("window_end"),
        "merchant_category",
        "status",
        "txn_count",
        "active_accounts",
        "total_amount"
    )
)

(
    df_gold_metrics.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{ckpt_base}/gold_metrics")
    .trigger(availableNow=True)
    .toTable("fintech_lakehouse.gold.realtime_txn_metrics")
).awaitTermination()
