from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE_TABLE = "cameroun_trade.bronze.faostat_food_balance"

@dp.materialized_view(
          name = "cameroun_trade.silver.faostat_food_balance",
          comment = "FAOSTAT Food Balance Sheets, cleaned and standardized: one row per area x item x element x year (annual, 2010-2024). Cleaning: FAOSTAT's M49 codes ship with a leading apostrophe (Excel artifact, e.g. '120) - stripped and zero-padded to the official 3-digit ISO M49 format matching Comtrade and CPI silver; FBS item codes carry an S prefix artifact (S2905) - stripped; rows with no value are dropped. Unit standardization: FAOSTAT's 9 unit labels ('1000 t', 't', 'million Kcal', 'kcal/cap/d', 'g/cap/d', 'kg/cap', '%', '1000 No', null) are mapped to unit_normalized (t, kcal, kcal/capita/day, g/capita/day, kg/capita/yr, percent, persons, index) plus unit_category (mass, energy, per-capita, ratio, population, index); value_base converts to the base unit (1000 t -> tonnes x1000, million Kcal -> kcal x1e6, 1000 No -> persons x1000) so quantities are directly comparable. Sourcing Flexibility Indicators have no FAOSTAT unit and are mapped to 'index'. Expectations: valid 3-digit M49, value present, sensible year, and a warn-level check that every unit maps to a known normalized unit (unmapped FAOSTAT units surface as warnings instead of silent nulls)."
          )

@dp.expect_or_drop("valid_m49", "area_m49 RLIKE '^[0-9]{3}$'")
@dp.expect_or_drop("value_present", "value IS NOT NULL")
@dp.expect_or_drop("valid_year", "year BETWEEN 2010 AND 2030")
@dp.expect("unit_mapped", "unit_normalized IS NOT NULL")

def silver_faostat_food_balance():
  return (
    spark.read.table(BRONZE_TABLE)
    .select(
      F.col("area_code").cast("int").alias("area_code"),
      # FAOSTAT stores M49 codes as '120 (leading apostrophe is an Excel
      # text-format artifact) - strip it, pad to the official 3-digit format.
      F.lpad(F.regexp_replace(F.col("area_code_m49"), "'", ""), 3, "0").alias("area_m49"),
      F.col("Area").alias("area_name"),
      F.col("item_code").cast("int").alias("item_code"),
      F.col("Item").alias("item_name"),
      # FBS item codes carry an S prefix artifact (S2905) - strip it.
      F.regexp_replace(F.col("item_code_fbs"), "^S", "").alias("item_code_fbs"),
      F.col("element_code").cast("int").alias("element_code"),
      F.col("Element").alias("element_name"),
      F.col("Year").cast("int").alias("year"),
      F.make_date(F.col("Year"), F.lit(1), F.lit(1)).alias("period_date"),
      F.col("Value").cast("double").alias("value"),
      F.col("Unit").alias("unit"),
      # ---- unit standardization: canonical name + category ----
      F.when(F.col("Unit") == "1000 t", F.lit("t"))
       .when(F.col("Unit") == "t", F.lit("t"))
       .when(F.col("Unit") == "million Kcal", F.lit("kcal"))
       .when(F.col("Unit") == "kcal/cap/d", F.lit("kcal/capita/day"))
       .when(F.col("Unit") == "g/cap/d", F.lit("g/capita/day"))
       .when(F.col("Unit") == "kg/cap", F.lit("kg/capita/yr"))
       .when(F.col("Unit") == "%", F.lit("percent"))
       .when(F.col("Unit") == "1000 No", F.lit("persons"))
       .when(F.col("Unit").isNull(), F.lit("index"))
       .otherwise(F.lit(None).cast("string")).alias("unit_normalized"),
      F.when(F.col("Unit").isin("1000 t", "t"), F.lit("mass"))
       .when(F.col("Unit") == "million Kcal", F.lit("energy_total"))
       .when(F.col("Unit") == "kcal/cap/d", F.lit("energy_per_capita_day"))
       .when(F.col("Unit") == "g/cap/d", F.lit("mass_per_capita_day"))
       .when(F.col("Unit") == "kg/cap", F.lit("mass_per_capita_year"))
       .when(F.col("Unit") == "%", F.lit("ratio"))
       .when(F.col("Unit") == "1000 No", F.lit("population"))
       .when(F.col("Unit").isNull(), F.lit("index"))
       .otherwise(F.lit(None).cast("string")).alias("unit_category"),
      # ---- value converted to the base unit of unit_normalized ----
      F.when(F.col("Unit") == "1000 t", F.col("Value") * 1000)
       .when(F.col("Unit") == "million Kcal", F.col("Value") * 1000000)
       .when(F.col("Unit") == "1000 No", F.col("Value") * 1000)
       .otherwise(F.col("Value")).cast("double").alias("value_base"),
      F.col("Flag").alias("flag"),
      F.col("Note").alias("note"),
      F.col("file_name")
    )
  )

# SCD Type 2: keep full history when FAOSTAT revises supply figures.
# This runtime's create_auto_cdc_from_snapshot_flow is a plain registration
# function returning None (not a decorator), so both calls are plain calls.
dp.create_streaming_table(
          name = "cameroun_trade.silver.faostat_food_balance_scd2",
          comment = "SCD Type 2 history of the FAOSTAT Food Balance Sheets silver table. Keys: area_code, item_code, element_code, year. When the source snapshot changes a record's values, the old version is closed (__END_AT set) and the new version inserted; current rows have null __END_AT."
          )

dp.create_auto_cdc_from_snapshot_flow(
          target = "cameroun_trade.silver.faostat_food_balance_scd2",
          source = "cameroun_trade.silver.faostat_food_balance",
          keys = ["area_code", "item_code", "element_code", "year"],
          stored_as_scd_type = "2"
          )