from pyspark import pipelines as dp
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/cameroun_trade/landing/comtrade_landing/Comtrade"

@dp.table(
          name = "cameroun_trade.bronze.comtrade_imports",
          comment = "Raw UN Comtrade Data API responses (Cameroon imports) landed as JSON in S3, one file per year x HS code. Kept as-is in bronze; the data array is exploded and cleaned in silver."
          )

def bronze_comtrade_imports():
  return (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(SOURCE_PATH)
    .withColumn("file_name", F.col("_metadata.file_path"))
    .withColumn("ingest_datetime", F.current_timestamp())
  )
         