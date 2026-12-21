from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
          name = "cameroun_trade.gold.fact_population",
          comment = "Population fact - one row per area x year with a single measure, population in persons. Built from FAOSTAT FBS element 511 (Total Population - Both sexes, published under item 2501 Population), which was deliberately excluded from fact_food_balance so it does not repeat per food item; the silver layer already scaled the source's thousands-unit to persons (verified: Cameroon 2023 = 28,372,690). Powers per-capita views (import kg per person, supply per person) and context for the risk dashboard. Keys: country_m49 (FK dim_country), period_id = year*100 (FK dim_period, annual grain)."
          )

@dp.expect_or_drop("valid_year", "year BETWEEN 1986 AND 2030")
@dp.expect("positive_population", "population IS NULL OR population > 0")

def fact_population():
  return (
    spark.read.table("cameroun_trade.silver.faostat_food_balance")
    .where(F.col("element_code") == 511)
    .groupBy("area_m49", "year")
    # max, not sum: one published value per area-year by construction
    .agg(F.max("value_base").alias("population"))
    .select(
      F.col("area_m49").alias("country_m49"),
      (F.col("year") * 100).cast("int").alias("period_id"),
      F.col("year").cast("int").alias("year"),
      F.round(F.col("population"), 0).cast("long").alias("population"),
    )
  )