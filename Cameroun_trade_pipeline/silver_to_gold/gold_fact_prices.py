from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
          name = "cameroun_trade.gold.fact_prices",
          comment = "Consumer price fact - one row per area x year-month, the CPI silver pivoted from its narrow item format into three measures: general_cpi_index (item 23012, 2015 = 100), food_cpi_index (item 23013, 2015 = 100), and food_inflation_pct (item 23014, year-on-year food price change in percent). Only the three base series enter; FAOSTAT's derived variants (weighted-average / median items 230121-230142) are excluded because they re-aggregate the same series - they remain available in silver if ever needed. Feeds the price-pressure views of the risk dashboard (is food getting more expensive when imports dip?). Keys: country_m49 (FK dim_country), period_id = year*100+month (FK dim_period, monthly grain)."
          )

@dp.expect_or_drop("valid_year", "year BETWEEN 1990 AND 2030")
@dp.expect_or_drop("valid_month", "month BETWEEN 1 AND 12")
@dp.expect("at_least_one_measure", "general_cpi_index IS NOT NULL OR food_cpi_index IS NOT NULL OR food_inflation_pct IS NOT NULL")

def fact_prices():
  return (
    spark.read.table("cameroun_trade.silver.consumer_price_indices")
    .where(F.col("item_code").isin([23012, 23013, 23014]))
    .groupBy("area_m49", "year", "month")
    # max, not sum: one row per item per month by construction, so max
    # simply picks the single published value.
    .agg(
      F.max(F.when(F.col("item_code") == 23012, F.col("value"))).alias("general_cpi_index"),
      F.max(F.when(F.col("item_code") == 23013, F.col("value"))).alias("food_cpi_index"),
      F.max(F.when(F.col("item_code") == 23014, F.col("value"))).alias("food_inflation_pct"),
    )
    .select(
      F.col("area_m49").alias("country_m49"),
      (F.col("year") * 100 + F.col("month")).cast("int").alias("period_id"),
      F.col("year").cast("int").alias("year"),
      F.col("month").cast("int").alias("month"),
      "general_cpi_index",
      "food_cpi_index",
      "food_inflation_pct",
    )
  )