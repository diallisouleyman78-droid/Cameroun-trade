from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import Window

# Comtrade's not-elsewhere-specified aggregates and unmapped areas (Other
# Asia 490, Areas 699, Other Africa 899, and unmapped 568/579/757) are kept
# in value totals, HHI and top_partner_share - unspecified sourcing
# concentration is real risk - but excluded from partner_count, which counts
# named suppliers only.
NES_PARTNERS = ["490", "699", "899", "568", "579", "757"]

CAMEROON_M49 = "120"
WINDOW_YEARS = 5

@dp.materialized_view(
          name = "cameroun_trade.gold.fact_product_risk",
          comment = "THE deliverable - import risk per product x trailing 5-year window for Cameroon (reporter fixed; one row per HS code per window-end year, so trends across windows are visible). Trade side (from fact_imports): supplier_hhi = sum of squared partner shares of import value over the window (0-1, concentration; nes aggregates count as pseudo-partners), top_partner_share, partner_count (named suppliers only, nes excluded), instability_cv = std/mean of yearly import value, total and average yearly import value. Supply side (from fact_food_balance via dim_product's fbs mapping, Cameroon only): import_dependency = average over window years of sum(import_qty_t)/sum(domestic_supply_t) across the mapped FBS items - computed because FAOSTAT publishes the dependency ratio only for aggregate items; fish sums its 4 habitat groups, wheat flour shares wheat's item by design, and a year with no supply data is skipped from the average. risk_score = 0.4*min(dependency,1) + 0.4*HHI + 0.2*min(CV,0.5)/0.5, capped components normalized to 0-1; risk_band = Low < 0.33 <= Medium < 0.66 <= High. Windows require all 5 consecutive years of comtrade coverage (2015-2023 data -> windows ending 2019-2023); products with zero imports in a window have no row (nothing to score)."
          )

@dp.expect_or_drop("valid_score", "risk_score BETWEEN 0 AND 1")
@dp.expect_or_drop("complete_window", "window_end_year - window_start_year = 4")
@dp.expect("valid_measures", "supplier_hhi IS NOT NULL AND supplier_hhi > 0")

def fact_product_risk():
  imports = spark.read.table("cameroun_trade.gold.fact_imports")
  dim_product = spark.read.table("cameroun_trade.gold.dim_product")
  fbs = spark.read.table("cameroun_trade.gold.fact_food_balance")

  # --- Windows: every window-end year whose 5 consecutive years all exist
  years = imports.select(F.col("year").alias("y")).distinct()
  windows = (
    years.select(F.col("y").alias("window_end_year"))
    .join(
      years.select(F.col("y").alias("window_start_year")),
      on=F.col("window_start_year").between(
        F.col("window_end_year") - (WINDOW_YEARS - 1), F.col("window_end_year")
      ),
    )
    .groupBy("window_end_year")
    .agg(
      F.min("window_start_year").alias("window_start_year"),
      F.count("*").alias("n_years"),
    )
    .where(F.col("n_years") == WINDOW_YEARS)
    .drop("n_years")
  )

  # --- Trade side: value within each window
  win_imports = imports.join(
    windows,
    on=F.col("year").between(F.col("window_start_year"), F.col("window_end_year")),
  )

  # Partner-level shares per product x window (for HHI, top share, count)
  partner_window = (
    win_imports.groupBy("hs_code", "window_start_year", "window_end_year", "country_m49")
    .agg(F.sum("value_usd").alias("partner_value"))
  )
  share_window = Window.partitionBy("hs_code", "window_start_year", "window_end_year")
  partner_shares = partner_window.withColumn(
    "share", F.col("partner_value") / F.sum("partner_value").over(share_window)
  )
  trade = (
    partner_shares.groupBy("hs_code", "window_start_year", "window_end_year")
    .agg(
      F.sum("partner_value").alias("total_import_value_usd"),
      F.sum(F.pow(F.col("share"), 2)).alias("supplier_hhi"),
      F.max("share").alias("top_partner_share"),
      F.sum(
        F.when(~F.col("country_m49").isin(NES_PARTNERS), F.lit(1)).otherwise(F.lit(0))
      ).alias("partner_count"),
    )
  )

  # Yearly values per product x window (for instability CV)
  yearly = (
    win_imports.groupBy("hs_code", "window_start_year", "window_end_year", "year")
    .agg(F.sum("value_usd").alias("yearly_value"))
  )
  stability = (
    yearly.groupBy("hs_code", "window_start_year", "window_end_year")
    .agg(
      (F.stddev_samp("yearly_value") / F.avg("yearly_value")).alias("instability_cv"),
      F.avg("yearly_value").alias("avg_yearly_import_value_usd"),
      F.count("yearly_value").alias("years_with_data"),
    )
  )

  # --- Supply side: dependency per product x window, Cameroon only,
  # linked through dim_product's fbs_item_codes bridge (fish summed,
  # wheat flour shares wheat's item)
  bridge = dim_product.select(
    "hs_code", F.explode("fbs_item_codes").alias("fbs_item_code")
  )
  cam_supply = (
    fbs.where(F.col("country_m49") == CAMEROON_M49)
    .join(bridge, on="fbs_item_code")
    .join(
      windows,
      on=F.col("year").between(F.col("window_start_year"), F.col("window_end_year")),
    )
  )
  dependency = (
    cam_supply.groupBy("hs_code", "window_start_year", "window_end_year", "year")
    .agg(
      F.sum("import_qty_t").alias("imports_t"),
      F.sum("domestic_supply_t").alias("supply_t"),
    )
    .select(
      "hs_code", "window_start_year", "window_end_year",
      (F.col("imports_t") / F.col("supply_t")).alias("dep_ratio"),
    )
    .groupBy("hs_code", "window_start_year", "window_end_year")
    .agg(F.avg("dep_ratio").alias("import_dependency"))
  )

  # --- Combine and score: components capped to 0-1 before weighting
  return (
    trade
    .join(stability, on=["hs_code", "window_start_year", "window_end_year"])
    .join(dependency, on=["hs_code", "window_start_year", "window_end_year"], how="left")
    .select(
      "hs_code",
      "window_start_year",
      "window_end_year",
      "import_dependency",
      "supplier_hhi",
      "instability_cv",
      "top_partner_share",
      "partner_count",
      "total_import_value_usd",
      "avg_yearly_import_value_usd",
      "years_with_data",
      (
        0.4 * F.least(F.coalesce(F.col("import_dependency"), F.lit(0.0)), F.lit(1.0))
        + 0.4 * F.col("supplier_hhi")
        + 0.2 * (F.least(F.coalesce(F.col("instability_cv"), F.lit(0.0)), F.lit(0.5)) / F.lit(0.5))
      ).alias("risk_score"),
    )
    .withColumn(
      "risk_band",
      F.when(F.col("risk_score") >= 0.66, F.lit("High"))
      .when(F.col("risk_score") >= 0.33, F.lit("Medium"))
      .otherwise(F.lit("Low")),
    )
  )