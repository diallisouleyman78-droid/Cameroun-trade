from pyspark import pipelines as dp
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/cameroun_trade/landing/comtrade_landing/Faostat/FoodBalanceSheets_E_All_Data_(Normalized)/"

@dp.table(
          name = "cameroun_trade.bronze.faostat_food_balance",
          comment = "Raw FAOSTAT Food Balance Sheets bulk CSV (all areas, normalized). Only the main All_Data file is ingested; the AreaCodes/Elements/Flags/ItemCodes reference files are excluded. Cleaned in silver."
          )

def bronze_faostat_food_balance():
  return (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("pathGlobFilter", "FoodBalanceSheets_E_All_Data_*.csv")
    .load(SOURCE_PATH)
    # Delta does not allow spaces/parentheses in column names
    .withColumnRenamed("Area Code", "area_code")
    .withColumnRenamed("Area Code (M49)", "area_code_m49")
    .withColumnRenamed("Item Code", "item_code")
    .withColumnRenamed("Item Code (FBS)", "item_code_fbs")
    .withColumnRenamed("Element Code", "element_code")
    .withColumnRenamed("Year Code", "year_code")
    .withColumn("file_name", F.col("_metadata.file_path"))
    .withColumn("ingest_datetime", F.current_timestamp())
  )