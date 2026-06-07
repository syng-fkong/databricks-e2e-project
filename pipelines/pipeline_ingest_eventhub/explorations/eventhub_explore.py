# Databricks notebook source
# MAGIC %md
# MAGIC # EventHub topic exploration
# MAGIC Interactive read of the `orders` Event Hub over the Kafka surface.
# MAGIC
# MAGIC **Serverless note:** `display()` on a streaming DataFrame needs an explicit
# MAGIC `checkpointLocation` (implicit temp checkpoints are disabled when DBFS is off).

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

# Source these from pipeline config / secrets in real runs; for ad-hoc exploration
# set them here (do NOT commit a real connection string).
EH_NAMESPACE = spark.conf.get("eh.namespace", "eh-ns-digital-sandpit")
EH_NAME = spark.conf.get("eh.name", "orders")
EH_CONN_STR = spark.conf.get("eh.connectionString")  # set via cluster/job conf or dbutils.secrets

# COMMAND ----------

KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": f"{EH_NAMESPACE}.servicebus.windows.net:9093",
    "subscribe": EH_NAME,
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.jaas.config": f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="{EH_CONN_STR}";',
    "kafka.request.timeout.ms": "60000",
    "kafka.session.timeout.ms": "30000",
    "maxOffsetsPerTrigger": "50000",
    # orders hub retention is short (1h); read new data and don't crash on purged offsets
    "startingOffsets": "latest",
    "failOnDataLoss": "false",
}

# COMMAND ----------

# DBTITLE 1,Read stream (explicit checkpoint required on serverless)
checkpoint_path = "/Volumes/fkong/01_bronze/checkpoints/explore_eventhub_raw"

df_raw = (
    spark.readStream
    .format("kafka")
    .options(**KAFKA_OPTIONS)
    .load()
)

# Pass checkpointLocation explicitly — this is the fix for
# [TEMP_CHECKPOINT_LOCATION_NOT_SUPPORTED] on serverless.
# With startingOffsets=latest, run 00_synthetic_data/04_eventhub_orders.py
# concurrently to see rows arrive.
display(df_raw, checkpointLocation=checkpoint_path)

# COMMAND ----------

df_parsed = (
    df_raw
    .withColumn("value_str", col("value").cast("string"))
    .withColumn("data", from_json("value_str", orders_schema))
    .select("data.*")
    .withColumnRenamed("timestamp", "order_timestamp")
)

display(df_parsed, checkpointLocation="/Volumes/fkong/01_bronze/checkpoints/explore_eventhub_parsed")
