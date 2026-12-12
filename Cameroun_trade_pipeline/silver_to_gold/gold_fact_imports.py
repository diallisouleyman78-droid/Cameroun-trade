from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
          name = "cameroun_trade.gold.fact_imports",
          comment = "Cameroon food imports per partner country x product x year - the trade fact that feeds supplier concentration (HHI) and import trends. Built from Comtrade silver (reporter = Cameroon, the 10 target HS codes, 2015-2023): inner join to dim_product enforces referential integrity (only scored products enter), measures aggregated per grain (SUM value/weight) so any future duplicate breakdowns in the source (e.g. mode-of-transport splits) collapse into one row per partner x product x year instead of double-counting. Keys: country_m49 (FK dim_country - the supplying partner), hs_code (FK dim_product), period_id = year*100 (FK dim_period, annual grain). Measures: value_usd (Comtrade primary_value), weight_kg (net weight in kg - null-padded for rows where Comtrade reports no quantity), has_quantity/is_reported quality flags. Expectations: 4-digit HS code, sensible year, positive import value."
          )

@dp.expect_or_drop("valid_hs_code", "hs_code RLIKE '^[0-9]{4}$'")
@dp.expect_or_drop("valid_year", "year BETWEEN 1986 AND 2030")
@dp.expect_or_drop("positive_value", "value_usd IS NOT NULL AND value_usd > 0")

def fact_imports():
  # Inner join to dim_product enforces the product foreign key:
  # any HS code not in the curated 10-product list cannot enter the fact.
  products = (
    spark.read.table("cameroun_trade.gold.dim_product")
    .select(F.col("hs_code").alias("cmd_code"))
  )
  return (
    spark.read.table("cameroun_trade.silver.comtrade_imports")
    .join(products, on="cmd_code", how="inner")
    # One row per partner x product x year: SUM collapses any duplicate
    # breakdowns in the source so HHI shares are never double-counted.
    .groupBy("partner_m49", "cmd_code", "ref_year")
    .agg(
      F.sum("primary_value").alias("value_usd"),
      F.sum("net_wgt").alias("weight_kg"),
      F.max("has_quantity").alias("has_quantity"),
      F.max("is_reported").alias("is_reported"),
    )
    .select(
      F.col("partner_m49").alias("country_m49"),
      F.col("cmd_code").alias("hs_code"),
      (F.col("ref_year") * 100).cast("int").alias("period_id"),
      F.col("ref_year").cast("int").alias("year"),
      "value_usd",
      "weight_kg",
      "has_quantity",
      "is_reported",
    )
  )