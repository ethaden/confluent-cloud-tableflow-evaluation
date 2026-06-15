import time
import datetime as dt
import pyspark.sql.functions as F
from pyspark.sql import DataFrame
import pyspark.pandas as ps
import pandas as pd

table_name = "ethaden_boyk_databricks_catalog.`lkc-382v2zj`.ethaden_azure_tableflow_topic"
table_name_with_latency = "ethaden_boyk_databricks_catalog.default.ethaden_azure_tableflow_topic_with_latency"
# WIPE the target table (BE CAREFUL HERE)
spark.sql(f"DELETE FROM {table_name_with_latency}")
# Create a volume in your catalog, see https://learn.microsoft.com/en-us/azure/databricks/volumes/utility-commands
# You can use the default schema or create your own
# For dedicatd acces mode, use this format: /Volumes/<catalog>/<schema>/<volume>/<your-volume>
# For standard acces mode, use this format: /Volumes/<catalog>/<schema>/<volume>/<your-volume>)
checkpoint_location = "/Volumes/ethaden_boyk_databricks_catalog/lkc-382v2zj/checkpoint/ethaden_azure_tableflow_topic"

# 1. Force the notebook display engine to allow massive raw text strings
spark.conf.set("spark.sql.repl.eagerEval.truncate", 99999)
# Enable the new real-time mode in your cluster by setting
# spark.databricks.streaming.realTimeMode.enabled true
# in your Spark settings. Use a dedicated compute VM.


# Read a Databricks table as a streaming DataFrame
streaming_df = (spark.readStream.format("delta")
    .option("startingVersion", "latest") # Just read new rows, not existing ones
    .table(table_name)
)

def assess_latency(input_stream_df):
    # Only try to print if the batch actually contains incoming data rows
    return (input_stream_df
        .withColumn("batch_processing_time", F.current_timestamp())
        .withColumn("time_diff_ms", F.timestamp_diff("MILLISECOND", "$$timestamp", "batch_processing_time"))
        .withColumn(
            "batch_latency_ms",
            F.when(F.col("time_diff_ms") <= 15*60*1000, F.col("time_diff_ms"))
            .otherwise(None)
        )
        #.withColumn("batch_latency_ms", (F.col("batch_processing_time").cast("double") - F.col("$$timestamp").cast("double")) * 1000)
        .withColumn("batch_latency_s", (F.col("batch_latency_ms")/1000))
        .withColumn("batch_latency_minutes", (F.col("batch_latency_ms")/60)))

def print_to_notebook_console(batch_df: DataFrame, batch_id: int):
    # Only try to print if the batch actually contains incoming data rows
    if batch_df.count() > 0:
        print(f"--- [Batch ID: {batch_id}] New Rows Arrived ---")
        # n=1000 ensures it prints up to 1000 rows *per micro-batch* without stopping
        # truncate=False forces the console to print full text strings
        filtered_batch_df = batch_df.select("$$timestamp", "$$timestamp-type", "name", "value", "unit", "batch_processing_time", "batch_latency_ms", "batch_latency_s", "time_diff_ms", "batch_latency_minutes")
        # First, sort by timestamp, descending
        sorted_df = filtered_batch_df.orderBy(F.col("$$timestamp-type").desc())
        # Take only the first 10 rows (the same limit we use for showing the data below)
        # Sort by timestamp again, ascending (we want to see the latest messages last, just get rid of old ones)
        limited_df = sorted_df.limit(10).orderBy(F.col("$$timestamp-type").asc())
        limited_df.show(n=10, truncate=False)
        print("\n") # Add spacing between stream bursts

# 3. Start the stream using the function as a custom processing sink
stream_with_latency_df = assess_latency(streaming_df)

delta_table_stream = (stream_with_latency_df.writeStream
    .foreachBatch(assess_latency)
    .trigger(processingTime="1 second")
    .format("delta")
    .option("checkpointLocation", checkpoint_location)
    .outputMode("Append")
    .toTable(table_name_with_latency))

console_stream = (stream_with_latency_df.writeStream
    .foreachBatch(print_to_notebook_console)
    .trigger(processingTime="1 second")
    .outputMode("Append")
    .start())

console_stream.awaitTermination()
delta_table_stream.awaitTermination()
