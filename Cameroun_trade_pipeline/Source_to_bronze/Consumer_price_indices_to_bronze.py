from pyspark import pipelines as dp
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/cameroun_trade/landing/comtrade_landing/Faostat/ConsumerPriceIndices_E_All_Data_(Normalized)/"

@dp.table(
          name = "cameroun_trade.bronze.consumer_price_indices",
          comment = "Raw FAOSTAT Consumer Price Indices bulk CSV (all areas, monthly from 2000, base 2015 = 100). Only the main All_Data file is ingested; the AreaCodes/Elements/Flags/ItemCodes reference files are excluded. Cleaned in silver."
          )

def bronze_consumer_price_indices():
    return (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("pathGlobFilter", "ConsumerPriceIndices_E_All_Data_*.csv")
    .load(SOURCE_PATH)
    # Delta does not allow spaces/parentheses in column names
    .withColumnRenamed("Area Code", "area_code")
    .withColumnRenamed("Area Code (M49)", "area_code_m49")
    .withColumnRenamed("Item Code", "item_code")
    .withColumnRenamed("Element Code", "element_code")
    .withColumnRenamed("Months Code", "months_code")
    .withColumnRenamed("Year Code", "year_code")
    .withColumn("file_name", F.col("_metadata.file_path"))
    .withColumn("ingest_datetime", F.current_timestamp())
    )       