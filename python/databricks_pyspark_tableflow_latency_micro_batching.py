# This experimental code streams data from a Tableflow Delta table which is managed by Confluent Cloud.
# It evaluates the time difference between the timestamp of each row and the current time and calculates a latency.
# Then it write the latency to a new table "table_name_with_latency" and in parallel to standard out (stdout).
# For showing the data printed to stdout, open the integrated Terminal in your Databricks workspace and use this command: tail -f /databricks/driver/logs/stdout
# Note, this is the console of the compute node. Therefore you will see additional log messages produced by the Databricks compute engine.

import time
import datetime as dt
import pyspark.sql.functions as F
from pyspark.sql import DataFrame, Window
import pyspark.pandas as ps
import pandas as pd

# CONFIGURATION
table_name = "ethaden_boyk_databricks_catalog.`lkc-382v2zj`.ethaden_azure_tableflow_topic_large"
# This table will be used for storing the incoming data and the calculated latency values. The table is created automatically if the user has appropriate access permissions on the catalog
table_name_with_latency = "ethaden_boyk_databricks_catalog.default.ethaden_azure_tableflow_topic_with_latency"
# Create a volume in your catalog, see https://learn.microsoft.com/en-us/azure/databricks/volumes/utility-commands
# You can use the default schema or create your own
# For dedicatd acces mode, use this format: /Volumes/<catalog>/<schema>/<volume>/<your-volume>
# For standard acces mode, use this format: /Volumes/<catalog>/<schema>/<volume>/<your-volume>)
checkpoint_location = "/Volumes/ethaden_boyk_databricks_catalog/lkc-382v2zj/checkpoint/ethaden_azure_tableflow_topic"
# Default: None. If set to a value of e.g. 15 minutes (15*60*1000 ms), rows created earlier than that (measured from the current time) are skipped
#skip_rows_older_than_ms = 15*60*1000 # Here, we use 15 minutes
skip_rows_older_than_ms = None
delete_earlier_latency_results = True
# END OF CONFIGURATION

# WIPE the target table (BE CAREFUL HERE)
if delete_earlier_latency_results:
    spark.sql(f"DROP TABLE IF EXISTS {table_name_with_latency}")
    # Wipe snapshot folder
    dbutils.fs.rm(checkpoint_location, recurse=True)


# 1. Force the notebook display engine to allow massive raw text strings
#spark.conf.set("spark.sql.repl.eagerEval.truncate", 99999)
# Enable the new real-time mode in your cluster by setting
# spark.databricks.streaming.realTimeMode.enabled true
# in your Spark settings. Use a dedicated compute VM.


# Read a Databricks table as a streaming DataFrame
streaming_df = (spark.readStream.format("delta")
    .option("startingVersion", "latest") # Just read new rows, not existing ones
    .option("skipChangeCommits", "true") # Ignore any changes
    .table(table_name)
)

def assess_latency(input_stream_df):
    # Calc the difference between the Kafka timestamp and the current time
    output_stream_df = (input_stream_df
        .withColumn("batch_processing_time", F.current_timestamp())
        .withColumn("time_diff_ms", F.timestamp_diff("MILLISECOND", "$$timestamp", "batch_processing_time")))
    # If you read the whole existing data in the input table (not just new rows), many of the pre-existing rows will have been produced long time ago and would bias our statistics
    # This, we allow to skip too old rows. If "skip_rows_older_than_ms" is
    # None: we just use the previously calulcated value,
    # an integer larger than 0: We set the "time_diff_ms" to "None" for rows that are older than this value
    if skip_rows_older_than_ms is None:
        output_stream_df = (output_stream_df
            .withColumn(
                "batch_latency_ms",
                F.col("time_diff_ms"))
            )
    else:
        output_stream_df = (output_stream_df
            .withColumn(
                "batch_latency_ms",
                F.when(F.col("time_diff_ms") <= skip_rows_older_than_ms, F.col("time_diff_ms"))
                .otherwise(None))
            )
    # For convenience, we calculate the latency in seconds and minutes, too.
    output_stream_df = (output_stream_df
        # Calculate seconds (rounded to two digits)
        .withColumn("batch_latency_s", F.round(F.col("batch_latency_ms")/1000, 2))
        # Calculate minutes (rounded to two digits)
        .withColumn("batch_latency_minutes", F.round(F.col("batch_latency_s")/60, 2))
    )
    return output_stream_df

def print_to_notebook_console(batch_df: DataFrame, batch_id: int):
    # Only try to print if the batch actually contains incoming data rows
    batch_df.cache()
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
    .toTable(
        table_name_with_latency, 
        queryName="stream_with_latency",
        format="delta",
        checkpointLocation=checkpoint_location,
        trigger="processingTime 1 second",
        outputMode="Append"
    ))

console_stream = (stream_with_latency_df.writeStream
    .foreachBatch(print_to_notebook_console)
    .trigger(processingTime="1 second")
    .outputMode("Append")
    .start())

# Only required when running standalone (not inside of a python notebook)
#console_stream.awaitTermination()
#delta_table_stream.awaitTermination()
