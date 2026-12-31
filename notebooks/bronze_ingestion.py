from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

SOURCE_PATH = "/Volumes/telecom/telecom_schema/landing/"

def bronze(file_name):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file_name", col("_metadata.file_path"))
    )

@dp.table(name="bronze_plans")
def bronze_plans():
    return bronze("plans.csv")

@dp.table(name="bronze_subscribers")
def bronze_subscribers():
    return bronze("subscribers.csv")

@dp.table(name="bronze_usage")
def bronze_usage():
    return bronze("usage.csv")

@dp.table(name="bronze_tickets")
def bronze_tickets():
    return bronze("tickets.csv")


SELECT COUNT(*) 
FROM telecom.default.bronze_plans; 
 
SELECT COUNT(*) 
FROM telecom.default.bronze_subscribers; 
 
SELECT COUNT(*) 
FROM telecom.default.bronze_usage; 
 
SELECT COUNT(*) 
FROM telecom.default.bronze_tickets;
