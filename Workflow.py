{
  "name": "RealTime-FinTech-CDC-Streaming-Pipeline",
  "email_notifications": {
    "no_alert_for_skipped_runs": true
  },
  "timeout_seconds": 3600,
  "max_concurrent_runs": 1,
  "job_clusters": [
    {
      "job_cluster_key": "streaming_job_cluster",
      "new_cluster": {
        "spark_version": "15.4.x-scala2.12",
        "node_type_id": "Standard_DS3_v2",
        "num_workers": 2,
        "data_security_mode": "USER_ISOLATION",
        "spark_conf": {
          "spark.databricks.delta.schema.autoMerge.enabled": "true"
        }
      }
    }
  ],
  "tasks": [
    {
      "task_key": "01_setup_environment",
      "job_cluster_key": "streaming_job_cluster",
      "notebook_task": {
        "notebook_path": "/Repos/BuramRohith/realtime-fintech-cdc-lakehouse/notebooks/01_setup_environment",
        "source": "GIT"
      },
      "max_retries": 1,
      "min_retry_interval_millis": 30000
    },
    {
      "task_key": "02_bronze_autoloader",
      "depends_on": [
        { "task_key": "01_setup_environment" }
      ],
      "job_cluster_key": "streaming_job_cluster",
      "notebook_task": {
        "notebook_path": "/Repos/BuramRohith/realtime-fintech-cdc-lakehouse/notebooks/03_bronze_autoloader",
        "source": "GIT"
      },
      "max_retries": 2,
      "min_retry_interval_millis": 30000
    },
    {
      "task_key": "03_silver_watermark_scd2",
      "depends_on": [
        { "task_key": "02_bronze_autoloader" }
      ],
      "job_cluster_key": "streaming_job_cluster",
      "notebook_task": {
        "notebook_path": "/Repos/BuramRohith/realtime-fintech-cdc-lakehouse/notebooks/04_silver_watermark_scd2",
        "source": "GIT"
      },
      "max_retries": 2,
      "min_retry_interval_millis": 30000
    },
    {
      "task_key": "04_gold_aggregations",
      "depends_on": [
        { "task_key": "03_silver_watermark_scd2" }
      ],
      "job_cluster_key": "streaming_job_cluster",
      "notebook_task": {
        "notebook_path": "/Repos/BuramRohith/realtime-fintech-cdc-lakehouse/notebooks/05_gold_aggregations",
        "source": "GIT"
      },
      "max_retries": 2,
      "min_retry_interval_millis": 30000
    }
  ],
  "git_source": {
    "git_url": "https://github.com",
    "git_provider": "gitHub",
    "git_branch": "main"
  },
  "trigger": {
    "pause_status": "UNPAUSED",
    "file_arrival": {
      "url": "/Volumes/fintech_lakehouse/bronze/landing_txns/"
    }
  }
}
