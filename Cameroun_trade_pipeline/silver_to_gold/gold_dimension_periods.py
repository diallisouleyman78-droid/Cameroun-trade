from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
          name = "cameroun_trade.gold.dim_period",
          comment = "Time dimension handling the pipeline's two grains: annual (Comtrade imports, FBS supply, trade matrix) and monthly (CPI prices). period_id is a compact unique key: year*100 + month for monthly rows (202303 = March 2023) and year*100 for annual rows (202300 = all of 2023), so annual and monthly never collide even though both sit on January 1 in period_date. Built from the distinct periods actually present in the silver tables: annual years from Comtrade/FBS/trade matrix (1986-2024 trade years, 2010-2024 supply, 2015-2023 imports), monthly from CPI (2000-01 to 2026-06). grain ('annual'/'monthly') tells facts which key they carry; period_label is display-ready ('2023' or '2023-03')."
          )

def dim_period():
  annual = (
    spark.read.table("cameroun_trade.silver.comtrade_imports")
    .select(F.col("ref_year").alias("y"))
    .union(
      spark.read.table("cameroun_trade.silver.faostat_food_balance")
      .select(F.col("year").alias("y"))
    )
    .union(
      spark.read.table("cameroun_trade.silver.detailed_trade_matrix")
      .select(F.col("year").alias("y"))
    )
    .where(F.col("y").isNotNull())
    .distinct()
    .select(
      (F.col("y") * 100).cast("int").alias("period_id"),
      F.make_date(F.col("y"), F.lit(1), F.lit(1)).alias("period_date"),
      F.col("y").cast("int").alias("year"),
      F.lit(None).cast("int").alias("month"),
      F.lit("annual").alias("grain"),
      F.col("y").cast("string").alias("period_label"),
    )
  )
  monthly = (
    spark.read.table("cameroun_trade.silver.consumer_price_indices")
    .select("period_date", "year", "month")
    .distinct()
    .select(
      (F.col("year") * 100 + F.col("month")).cast("int").alias("period_id"),
      "period_date",
      "year",
      "month",
      F.lit("monthly").alias("grain"),
      F.concat_ws("-", F.col("year").cast("string"), F.lpad(F.col("month").cast("string"), 2, "0")).alias("period_label"),
    )
  )
  return (
    annual
    .unionByName(monthly)
  )