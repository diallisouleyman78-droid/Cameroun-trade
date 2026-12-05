from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE_TABLE = "cameroun_trade.bronze.consumer_price_indices"

# Short display names for FAOSTAT's long official country names
# (e.g. "Netherlands (Kingdom of the)" -> "Netherlands").
# Unmapped names pass through unchanged.
COUNTRY_NAME_OVERRIDES = {
  "Netherlands (Kingdom of the)": "Netherlands",
  "United Kingdom of Great Britain and Northern Ireland": "United Kingdom",
  "United States of America": "United States",
  "United States Minor Outlying Islands": "US Minor Outlying Islands",
  "South Georgia and the South Sandwich Islands": "South Georgia",
  "Heard Island and McDonald Islands": "Heard & McDonald Is.",
  "Democratic People's Republic of Korea": "North Korea",
  "Republic of Korea": "South Korea",
  "Venezuela (Bolivarian Republic of)": "Venezuela",
  "Bolivia (Plurinational State of)": "Bolivia",
  "Iran (Islamic Republic of)": "Iran",
  "Micronesia (Federated States of)": "Micronesia",
  "Democratic Republic of the Congo": "DR Congo",
  "Lao People's Democratic Republic": "Laos",
  "Svalbard and Jan Mayen Islands": "Svalbard & Jan Mayen",
  "Canton and Enderbury Islands": "Canton & Enderbury Is.",
  "United Republic of Tanzania": "Tanzania",
  "China, Taiwan Province of": "Taiwan",
  "China, Hong Kong SAR": "Hong Kong",
  "China, Macao SAR": "Macao",
  "China, mainland": "China",
  "Syrian Arab Republic": "Syria",
  "Russian Federation": "Russia",
  "Republic of Moldova": "Moldova",
  "Brunei Darussalam": "Brunei",
  "Viet Nam": "Vietnam",
  "Türkiye": "Turkey",
}
_country_name_map = F.create_map(
  *[F.lit(x) for pair in COUNTRY_NAME_OVERRIDES.items() for x in pair]
)

@dp.materialized_view(
          name = "cameroun_trade.silver.consumer_price_indices",
          comment = "FAOSTAT Consumer Price Indices, cleaned and standardized: one row per area x item x element x month x year. Cleaning: FAOSTAT's M49 codes ship with a leading apostrophe (an Excel text-format artifact, e.g. '120) - stripped and zero-padded to the official 3-digit ISO M49 format so this table joins directly to Comtrade silver; long official country names shortened for readability (Netherlands (Kingdom of the) -> Netherlands); rows with no value are dropped; Note and Flag quality fields kept. Standardization: month derived from FAOSTAT months_code (7001-7012 = Jan-Dec) plus period_date as a real DATE time key; element_code distinguishes index levels (6125, base 2015=100) from percent change (6121). Values can legitimately be negative (deflation) or very large (hyperinflation) so only null values are rejected. Expectations: valid 3-digit M49, value present, sensible year and month codes."
          )

@dp.expect_or_drop("valid_m49", "area_m49 RLIKE '^[0-9]{3}$'")
@dp.expect_or_drop("value_present", "value IS NOT NULL")
@dp.expect_or_drop("valid_year", "year BETWEEN 2000 AND 2030")
@dp.expect_or_drop("valid_month", "months_code BETWEEN 7001 AND 7012")

def silver_consumer_price_indices():
  return (
    spark.read.table(BRONZE_TABLE)
    .select(
      F.col("area_code").cast("int").alias("area_code"),
      # FAOSTAT stores M49 codes as '120 (leading apostrophe is an Excel
      # text-format artifact) - strip it, pad to the official 3-digit format.
      F.lpad(F.regexp_replace(F.col("area_code_m49"), "'", ""), 3, "0").alias("area_m49"),
      F.coalesce(_country_name_map[F.col("Area")], F.col("Area")).alias("area_name"),
      F.col("item_code").cast("int").alias("item_code"),
      F.col("Item").alias("item_name"),
      F.col("element_code").cast("int").alias("element_code"),
      F.col("Element").alias("element_name"),
      F.col("months_code").cast("int").alias("months_code"),
      F.col("Months").alias("month_label"),
      (F.col("months_code") - 7000).cast("int").alias("month"),
      F.col("Year").cast("int").alias("year"),
      F.make_date(F.col("Year"), F.col("months_code") - 7000, F.lit(1)).alias("period_date"),
      F.col("Value").cast("double").alias("value"),
      F.col("Unit").alias("unit"),
      F.col("Flag").alias("flag"),
      F.col("Note").alias("note"),
      F.col("file_name")
    )
  )

# SCD Type 2: keep full history when FAOSTAT revises index values.
# This runtime's create_auto_cdc_from_snapshot_flow is a plain registration
# function returning None (not a decorator), so both calls are plain calls.
dp.create_streaming_table(
          name = "cameroun_trade.silver.consumer_price_indices_scd2",
          comment = "SCD Type 2 history of the FAOSTAT Consumer Price Indices silver table. Keys: area_code, item_code, element_code, months_code, year. When the source snapshot changes a record's values, the old version is closed (__END_AT set) and the new version inserted; current rows have null __END_AT."
          )

dp.create_auto_cdc_from_snapshot_flow(
          target = "cameroun_trade.silver.consumer_price_indices_scd2",
          source = "cameroun_trade.silver.consumer_price_indices",
          keys = ["area_code", "item_code", "element_code", "months_code", "year"],
          stored_as_scd_type = "2"
          )
