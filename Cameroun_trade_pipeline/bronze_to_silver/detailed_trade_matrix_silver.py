from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE_TABLE = "cameroun_trade.bronze.detailed_trade_matrix"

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
          name = "cameroun_trade.silver.detailed_trade_matrix",
          comment = "FAOSTAT Detailed Trade Matrix, cleaned and standardized: one row per reporter x partner x item x element x year (1986-2024). Cleaning: FAOSTAT's M49 codes on BOTH reporter and partner columns ship with a leading apostrophe (Excel artifact) - stripped and zero-padded to the official 3-digit ISO M49 format matching Comtrade, CPI and FBS silver; long official country names shortened for readability (e.g. Netherlands (Kingdom of the) -> Netherlands, China, mainland -> China); CPC item codes carry the same apostrophe artifact ('F1232) - stripped; no World pseudo-partner rows exist in this source (verified). Unit standardization: FAOSTAT's 5 unit labels ('1000 USD', 't', 'An', '1000 An', 'No') mapped to unit_normalized (usd, t, animals, number) plus unit_category (money, mass, animal_count, count); value_base converts to the base unit ('1000 USD' -> USD x1000, '1000 An' -> animals x1000) so values are directly comparable. Elements: 5622/5922 = import/export value (money), 5610/5910 = import/export quantity in tonnes, 5608-5609/5908-5909 = quantities in animals for live-animal items, 5607/5907 = quantities in number of pieces. Expectations: valid 3-digit M49 on both sides, value present, sensible year, and a warn-level check that every unit maps to a known normalized unit."
          )

@dp.expect_or_drop("valid_reporter_m49", "reporter_m49 RLIKE '^[0-9]{3}$'")
@dp.expect_or_drop("valid_partner_m49", "partner_m49 RLIKE '^[0-9]{3}$'")
@dp.expect_or_drop("value_present", "value IS NOT NULL")
@dp.expect_or_drop("valid_year", "year BETWEEN 1986 AND 2030")
@dp.expect("unit_mapped", "unit_normalized IS NOT NULL")

def silver_detailed_trade_matrix():
  return (
    spark.read.table(BRONZE_TABLE)
    .select(
      F.col("reporter_country_code").cast("int").alias("reporter_code"),
      # FAOSTAT stores M49 codes as '120 (leading apostrophe is an Excel
      # text-format artifact) - strip it, pad to the official 3-digit format.
      F.lpad(F.regexp_replace(F.col("reporter_country_code_m49"), "'", ""), 3, "0").alias("reporter_m49"),
      F.coalesce(_country_name_map[F.col("reporter_countries")], F.col("reporter_countries")).alias("reporter_name"),
      F.col("partner_country_code").cast("int").alias("partner_code"),
      F.lpad(F.regexp_replace(F.col("partner_country_code_m49"), "'", ""), 3, "0").alias("partner_m49"),
      F.coalesce(_country_name_map[F.col("partner_countries")], F.col("partner_countries")).alias("partner_name"),
      F.col("item_code").cast("int").alias("item_code"),
      F.col("Item").alias("item_name"),
      # CPC item codes carry the same apostrophe artifact ('F1232) - strip it.
      F.regexp_replace(F.col("item_code_cpc"), "^'", "").alias("item_code_cpc"),
      F.col("element_code").cast("int").alias("element_code"),
      F.col("Element").alias("element_name"),
      F.col("Year").cast("int").alias("year"),
      F.make_date(F.col("Year"), F.lit(1), F.lit(1)).alias("period_date"),
      F.col("Value").cast("double").alias("value"),
      F.col("Unit").alias("unit"),
      # ---- unit standardization: canonical name + category ----
      F.when(F.col("Unit") == "1000 USD", F.lit("usd"))
       .when(F.col("Unit") == "t", F.lit("t"))
       .when(F.col("Unit") == "An", F.lit("animals"))
       .when(F.col("Unit") == "1000 An", F.lit("animals"))
       .when(F.col("Unit") == "No", F.lit("number"))
       .otherwise(F.lit(None).cast("string")).alias("unit_normalized"),
      F.when(F.col("Unit") == "1000 USD", F.lit("money"))
       .when(F.col("Unit") == "t", F.lit("mass"))
       .when(F.col("Unit").isin("An", "1000 An"), F.lit("animal_count"))
       .when(F.col("Unit") == "No", F.lit("count"))
       .otherwise(F.lit(None).cast("string")).alias("unit_category"),
      # ---- value converted to the base unit of unit_normalized ----
      F.when(F.col("Unit") == "1000 USD", F.col("Value") * 1000)
       .when(F.col("Unit") == "1000 An", F.col("Value") * 1000)
       .otherwise(F.col("Value")).cast("double").alias("value_base"),
      F.col("Flag").alias("flag"),
      F.col("file_name")
    )
  )

# SCD Type 2: keep full history when FAOSTAT revises trade figures.
# This runtime's create_auto_cdc_from_snapshot_flow is a plain registration
# function returning None (not a decorator), so both calls are plain calls.
dp.create_streaming_table(
          name = "cameroun_trade.silver.detailed_trade_matrix_scd2",
          comment = "SCD Type 2 history of the FAOSTAT Detailed Trade Matrix silver table. Keys: reporter_code, partner_code, item_code, element_code, year. When the source snapshot changes a record's values, the old version is closed (__END_AT set) and the new version inserted; current rows have null __END_AT."
          )

dp.create_auto_cdc_from_snapshot_flow(
          target = "cameroun_trade.silver.detailed_trade_matrix_scd2",
          source = "cameroun_trade.silver.detailed_trade_matrix",
          keys = ["reporter_code", "partner_code", "item_code", "element_code", "year"],
          stored_as_scd_type = "2"
          )