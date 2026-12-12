from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Dissolved or merged entities that still appear in the data because the
# Detailed Trade Matrix reaches back to 1986. Flagged so gold consumers
# can filter to current countries with is_historical = false.
# 058 Belgium-Luxembourg, 128 Canton & Enderbury Is., 200 Czechoslovakia,
# 230 Ethiopia PDR, 736 Sudan (former), 810 USSR, 890 Yugoslav SFR,
# 891 Serbia and Montenegro.
HISTORICAL_M49 = ["058", "128", "200", "230", "736", "810", "890", "891"]

# Comtrade uses UN area codes that differ from FAOSTAT's ISO M49 for a few
# countries and adds special aggregates that FAOSTAT does not track at all.
# These partners appear ONLY in comtrade silver, so they never receive a
# FAOSTAT name; map them explicitly so dashboards never show blank names.
# 251 = Comtrade's France (FAOSTAT uses 250), 842 = Comtrade's USA
# (FAOSTAT uses 840), 490/699/899 are not-elsewhere-specified aggregates,
# 652 Saint Barthelemy is ISO but not tracked by FAOSTAT.
COMTRADE_ONLY_NAMES = {
  "251": "France",
  "842": "United States",
  "652": "Saint Barthélemy",
  "490": "Other Asia (nes)",
  "699": "Areas (nes)",
  "899": "Other Africa (nes)",
  "568": "Other (Comtrade)",
  "579": "Other (Comtrade)",
  "757": "Other (Comtrade)",
}
_comtrade_only_names = F.create_map(
  *[F.lit(x) for pair in COMTRADE_ONLY_NAMES.items() for x in pair]
)

@dp.materialized_view(
          name = "cameroun_trade.gold.dim_country",
          comment = "Country dimension - one row per M49 code, the unified join key across all sources. Built from the union of all four silver tables: FAOSTAT Food Balance, CPI and Detailed Trade Matrix (reporter and partner sides) provide names; Comtrade provides Cameroon and its partners (no names - names come from the FAOSTAT sources, except Comtrade-only partners which are named explicitly: Comtrade uses its own area codes for France (251) and the USA (842) that differ from FAOSTAT's ISO codes, plus not-elsewhere-specified aggregates 490 Other Asia / 699 Areas / 899 Other Africa). Presence flags show which sources cover each country (in_comtrade, in_cpi, in_fbs, in_trade_matrix); is_historical flags dissolved/merged entities that still appear because the trade matrix reaches back to 1986 (USSR, Czechoslovakia, Yugoslavia SFR, Serbia and Montenegro, Sudan (former), Belgium-Luxembourg, Ethiopia PDR, Canton and Enderbury). Short display names were standardized in silver (Netherlands (Kingdom of the) -> Netherlands). Gold facts reference this dimension via country_m49; expectation drops any non 3-digit M49 and warns on countries with no name."
          )

@dp.expect_or_drop("valid_m49", "country_m49 RLIKE '^[0-9]{3}$'")
@dp.expect("name_present", "country_name IS NOT NULL")

def dim_country():
  fbs = (
    spark.read.table("cameroun_trade.silver.faostat_food_balance")
    .select(
      F.col("area_m49").alias("country_m49"),
      F.col("area_name").alias("country_name"),
      F.lit(True).alias("in_fbs"),
      F.lit(False).alias("in_cpi"),
      F.lit(False).alias("in_trade_matrix"),
      F.lit(False).alias("in_comtrade"),
    )
  )
  cpi = (
    spark.read.table("cameroun_trade.silver.consumer_price_indices")
    .select(
      F.col("area_m49").alias("country_m49"),
      F.col("area_name").alias("country_name"),
      F.lit(False).alias("in_fbs"),
      F.lit(True).alias("in_cpi"),
      F.lit(False).alias("in_trade_matrix"),
      F.lit(False).alias("in_comtrade"),
    )
  )
  tdm_reporters = (
    spark.read.table("cameroun_trade.silver.detailed_trade_matrix")
    .select(
      F.col("reporter_m49").alias("country_m49"),
      F.col("reporter_name").alias("country_name"),
      F.lit(False).alias("in_fbs"),
      F.lit(False).alias("in_cpi"),
      F.lit(True).alias("in_trade_matrix"),
      F.lit(False).alias("in_comtrade"),
    )
  )
  tdm_partners = (
    spark.read.table("cameroun_trade.silver.detailed_trade_matrix")
    .select(
      F.col("partner_m49").alias("country_m49"),
      F.col("partner_name").alias("country_name"),
      F.lit(False).alias("in_fbs"),
      F.lit(False).alias("in_cpi"),
      F.lit(True).alias("in_trade_matrix"),
      F.lit(False).alias("in_comtrade"),
    )
  )
  # Comtrade silver has no country names - it contributes M49 codes and
  # the flag only; the FAOSTAT sources fill in the name.
  comtrade_partners = (
    spark.read.table("cameroun_trade.silver.comtrade_imports")
    .select(
      F.col("partner_m49").alias("country_m49"),
      F.lit(None).cast("string").alias("country_name"),
      F.lit(False).alias("in_fbs"),
      F.lit(False).alias("in_cpi"),
      F.lit(False).alias("in_trade_matrix"),
      F.lit(True).alias("in_comtrade"),
    )
  )
  comtrade_reporter = (
    spark.read.table("cameroun_trade.silver.comtrade_imports")
    .select(
      F.col("reporter_m49").alias("country_m49"),
      F.lit(None).cast("string").alias("country_name"),
      F.lit(False).alias("in_fbs"),
      F.lit(False).alias("in_cpi"),
      F.lit(False).alias("in_trade_matrix"),
      F.lit(True).alias("in_comtrade"),
    )
  )
  return (
    fbs
    .unionByName(cpi)
    .unionByName(tdm_reporters)
    .unionByName(tdm_partners)
    .unionByName(comtrade_partners)
    .unionByName(comtrade_reporter)
    .groupBy("country_m49")
    .agg(
      F.min("country_name").alias("country_name"),
      F.max("in_fbs").alias("in_fbs"),
      F.max("in_cpi").alias("in_cpi"),
      F.max("in_trade_matrix").alias("in_trade_matrix"),
      F.max("in_comtrade").alias("in_comtrade"),
    )
    .select(
      "country_m49",
      F.coalesce(
        F.col("country_name"),
        _comtrade_only_names[F.col("country_m49")],
      ).alias("country_name"),
      F.col("country_m49").isin(HISTORICAL_M49).alias("is_historical"),
      "in_comtrade",
      "in_cpi",
      "in_fbs",
      "in_trade_matrix",
    )
  )