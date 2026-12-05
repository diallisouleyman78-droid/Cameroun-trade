from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE_TABLE = "cameroun_trade.bronze.comtrade_imports"

@dp.materialized_view(
          name = "cameroun_trade.silver.comtrade_imports",
          comment = "Comtrade import records exploded from the bronze data arrays: one row per reporter x partner x HS code x year. World totals (partnerCode=0) and second-partner breakdowns (partner2Code!=0) excluded - verified 2022-2023 totals cover all partners. API string types cast to numeric/boolean; cmd_code kept as string to preserve leading zeros. Cleaning: dead columns dropped (cif_value, fob_value, mot_code, qty - all duplicates or constants); no-quantity rows (unit code -1) get null weight plus has_quantity flag; hs2_sector derived for product grouping. Standardization: period_date as the common DATE time key; partner_m49/reporter_m49 as zero-padded 3-digit M49 strings matching the ISO standard (FAOSTAT's M49 values carry a leading apostrophe and will be normalized to this format in their silver layer). Expectations: hard invariants drop bad rows (valid partner, HS4 code, positive value, sensible year, weight consistency); annual_period warns if monthly data ever appears."
          )

@dp.expect("annual_period", "ref_month = 52")
@dp.expect_or_drop("valid_partner", "partner_m49 IS NOT NULL AND partner_code > 0")
@dp.expect_or_drop("valid_hs4_code", "LENGTH(cmd_code) = 4")
@dp.expect_or_drop("positive_value", "primary_value IS NOT NULL AND primary_value > 0")
@dp.expect_or_drop("valid_year", "ref_year BETWEEN 2015 AND 2030")
@dp.expect_or_drop("weight_consistent", "NOT has_quantity OR net_wgt IS NOT NULL")

def silver_comtrade_imports():
  return (
    spark.read.table(BRONZE_TABLE)
    .where(F.size("data") > 0)
    .select("file_name", F.explode("data").alias("rec"))
    .select("file_name", "rec.*")
    .where((F.col("partnerCode") != "0") & (F.col("partner2Code") == "0"))
    .select(
      F.lpad(F.col("reporterCode"), 3, "0").alias("reporter_m49"),
      F.col("reporterCode").cast("int").alias("reporter_code"),
      F.lpad(F.col("partnerCode"), 3, "0").alias("partner_m49"),
      F.col("partnerCode").cast("int").alias("partner_code"),
      F.col("cmdCode").alias("cmd_code"),
      F.substring(F.col("cmdCode"), 1, 2).alias("hs2_sector"),
      F.col("flowCode").alias("flow_code"),
      F.col("refYear").cast("int").alias("ref_year"),
      F.make_date(F.col("refYear"), F.lit(1), F.lit(1)).alias("period_date"),
      F.col("refMonth").cast("int").alias("ref_month"),
      F.col("primaryValue").cast("double").alias("primary_value"),
      # unit_code -1 = quantity not reported: a 0 weight means unknown, not zero kg
      F.when(F.col("qtyUnitCode") == 8, F.col("netWgt").cast("double")).alias("net_wgt"),
      F.col("qtyUnitCode").cast("int").alias("qty_unit_code"),
      (F.col("qtyUnitCode") == 8).alias("has_quantity"),
      F.col("isReported").cast("boolean").alias("is_reported"),
      F.col("isQtyEstimated").cast("boolean").alias("is_qty_estimated"),
      F.col("isNetWgtEstimated").cast("boolean").alias("is_net_wgt_estimated"),
      F.col("file_name")
    )
  )

# SCD Type 2: keep full history when Comtrade revises values.
# This runtime's create_auto_cdc_from_snapshot_flow is a plain registration
# function returning None (not a decorator), so both calls are plain calls.
dp.create_streaming_table(
          name = "cameroun_trade.silver.comtrade_imports_scd2",
          comment = "SCD Type 2 history of the Comtrade import silver table. Keys: ref_year, partner_code, cmd_code. When the source silver snapshot changes a record's values, the old version is closed (__END_AT set) and the new version inserted; current rows have null __END_AT."
          )

dp.create_auto_cdc_from_snapshot_flow(
          target = "cameroun_trade.silver.comtrade_imports_scd2",
          source = "cameroun_trade.silver.comtrade_imports",
          keys = ["ref_year", "partner_code", "cmd_code"],
          stored_as_scd_type = "2"
          )