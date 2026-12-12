from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
          name = "cameroun_trade.gold.fact_food_balance",
          comment = "Food supply fact - one row per area x FBS item x year, FAOSTAT's narrow element format pivoted wide: 27 narrow elements become 26 measure columns (flows in tonnes, per-capita nutrition, dependency and sourcing-flexibility ratios) so a single row answers how much of each food a country produces, imports, exports and eats. Dairy handling: FAOSTAT publishes Milk - Excluding Butter under both item 2848 and 2948 with identical values (verified globally per element) but the dependency ratios (elements 501/502) only under 2948 - the build relabels 2948 to 2848 so the group-by collapses the phantom duplicate instead of double-counting, while rescuing dairy's dependency ratio; max (not sum) aggregation makes the collapse safe. Element 511 Total Population is excluded here (it repeats per item) - it belongs to fact_population. Keys: country_m49 (FK dim_country), fbs_item_code + item_name (degenerate - the 124 FBS products, linked to the 10 scored products via dim_product.fbs_item_codes array), period_id = year*100 (FK dim_period, annual grain). Measures in base units standardized in silver (t, kcal/capita/day, g/capita/day, percent)."
          )

@dp.expect_or_drop("valid_year", "year BETWEEN 1986 AND 2030")
@dp.expect_or_drop("valid_item", "fbs_item_code > 0")

def fact_food_balance():
  return (
    spark.read.table("cameroun_trade.silver.faostat_food_balance")
    .select(
      F.col("area_m49").alias("country_m49"),
      # Dairy: relabel FAOSTAT's duplicate item 2948 ("Milk - Excluding
      # Butter", identical values to 2848) onto 2848 so the group-by below
      # collapses the phantom duplicate - while keeping the dependency
      # ratios that FAOSTAT publishes only under 2948.
      F.when(F.col("item_code") == 2948, F.lit(2848))
      .otherwise(F.col("item_code"))
      .cast("int")
      .alias("fbs_item_code"),
      "item_name",
      "element_code",
      "year",
      "value_base",
    )
    # Population (element 511) is area-level, not a supply measure -
    # it must not repeat per item; fact_population owns it.
    .where(F.col("element_code") != 511)
    .groupBy("country_m49", "fbs_item_code", "item_name", "year")
    # max, not sum: the grain is unique per element, so max simply picks
    # the single value - and collapses the 2848/2948 dairy overlap safely
    # instead of doubling it.
    .agg(
      # Supply flows, base unit tonnes (1000 t scaled in silver)
      F.max(F.when(F.col("element_code") == 5511, F.col("value_base"))).alias("production_t"),
      F.max(F.when(F.col("element_code") == 5611, F.col("value_base"))).alias("import_qty_t"),
      F.max(F.when(F.col("element_code") == 5911, F.col("value_base"))).alias("export_qty_t"),
      F.max(F.when(F.col("element_code") == 5301, F.col("value_base"))).alias("domestic_supply_t"),
      F.max(F.when(F.col("element_code") == 5142, F.col("value_base"))).alias("food_t"),
      F.max(F.when(F.col("element_code") == 5521, F.col("value_base"))).alias("feed_t"),
      F.max(F.when(F.col("element_code") == 5527, F.col("value_base"))).alias("seed_t"),
      F.max(F.when(F.col("element_code") == 5123, F.col("value_base"))).alias("losses_t"),
      F.max(F.when(F.col("element_code") == 5131, F.col("value_base"))).alias("processing_t"),
      F.max(F.when(F.col("element_code") == 5170, F.col("value_base"))).alias("residuals_t"),
      F.max(F.when(F.col("element_code") == 5171, F.col("value_base"))).alias("tourist_consumption_t"),
      F.max(F.when(F.col("element_code") == 5154, F.col("value_base"))).alias("other_uses_t"),
      F.max(F.when(F.col("element_code") == 5072, F.col("value_base"))).alias("stock_variation_t"),
      # Nutrition, per capita per day
      F.max(F.when(F.col("element_code") == 664, F.col("value_base"))).alias("food_supply_kcal_cap_day"),
      F.max(F.when(F.col("element_code") == 674, F.col("value_base"))).alias("protein_g_cap_day"),
      F.max(F.when(F.col("element_code") == 684, F.col("value_base"))).alias("fat_g_cap_day"),
      F.max(F.when(F.col("element_code") == 645, F.col("value_base"))).alias("food_supply_kg_cap_year"),
      # Nutrition, totals
      F.max(F.when(F.col("element_code") == 661, F.col("value_base"))).alias("food_supply_kcal_total"),
      F.max(F.when(F.col("element_code") == 671, F.col("value_base"))).alias("protein_supply_t"),
      F.max(F.when(F.col("element_code") == 681, F.col("value_base"))).alias("fat_supply_t"),
      # Risk-model ratios (percent, 0-100 scale as published by FAOSTAT)
      F.max(F.when(F.col("element_code") == 501, F.col("value_base"))).alias("import_dependency_ratio"),
      F.max(F.when(F.col("element_code") == 502, F.col("value_base"))).alias("export_to_supply_ratio"),
      # Sourcing Flexibility Indicators - published only for key staples
      F.max(F.when(F.col("element_code") == 503, F.col("value_base"))).alias("sourcing_flexibility_qty"),
      F.max(F.when(F.col("element_code") == 504, F.col("value_base"))).alias("sourcing_flexibility_kcal"),
      F.max(F.when(F.col("element_code") == 505, F.col("value_base"))).alias("sourcing_flexibility_protein"),
      F.max(F.when(F.col("element_code") == 506, F.col("value_base"))).alias("sourcing_flexibility_fat"),
    )
    .select(
      "country_m49",
      "fbs_item_code",
      "item_name",
      (F.col("year") * 100).cast("int").alias("period_id"),
      F.col("year").cast("int").alias("year"),
      "production_t",
      "import_qty_t",
      "export_qty_t",
      "domestic_supply_t",
      "food_t",
      "feed_t",
      "seed_t",
      "losses_t",
      "processing_t",
      "residuals_t",
      "tourist_consumption_t",
      "other_uses_t",
      "stock_variation_t",
      "food_supply_kcal_cap_day",
      "protein_g_cap_day",
      "fat_g_cap_day",
      "food_supply_kg_cap_year",
      "food_supply_kcal_total",
      "protein_supply_t",
      "fat_supply_t",
      "import_dependency_ratio",
      "export_to_supply_ratio",
      "sourcing_flexibility_qty",
      "sourcing_flexibility_kcal",
      "sourcing_flexibility_protein",
      "sourcing_flexibility_fat",
    )
  )