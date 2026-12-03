from pyspark import pipelines as dp
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/cameroun_trade/landing/comtrade_landing/Faostat/Trade_DetailedTradeMatrix_E_All_Data_(Normalized)/"

@dp.table(
          name = "cameroun_trade.bronze.detailed_trade_matrix",
          comment = "Raw FAOSTAT Detailed Trade Matrix bulk CSV (all reporters x partners x items, normalized). Only the main All_Data file is ingested; the Elements/Flags/ItemCodes/PartnerCountries/ReporterCountries reference files are excluded. Cleaned in silver."
          )

def bronze_detailed_trade_matrix():
  return (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("pathGlobFilter", "Trade_DetailedTradeMatrix_E_All_Data_*.csv")
    .load(SOURCE_PATH)
    # Delta does not allow spaces/parentheses in column names
    .withColumnRenamed("Reporter Country Code", "reporter_country_code")
    .withColumnRenamed("Reporter Country Code (M49)", "reporter_country_code_m49")
    .withColumnRenamed("Reporter Countries", "reporter_countries")
    .withColumnRenamed("Partner Country Code", "partner_country_code")
    .withColumnRenamed("Partner Country Code (M49)", "partner_country_code_m49")
    .withColumnRenamed("Partner Countries", "partner_countries")
    .withColumnRenamed("Item Code", "item_code")
    .withColumnRenamed("Item Code (CPC)", "item_code_cpc")
    .withColumnRenamed("Element Code", "element_code")
    .withColumnRenamed("Year Code", "year_code")
    .withColumn("file_name", F.col("_metadata.file_path"))
    .withColumn("ingest_datetime", F.current_timestamp())
  )