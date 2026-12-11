from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Hand-curated bridge between the Comtrade HS codes tracked by this project
# and the FAOSTAT FBS item codes that measure the supply of the same food.
# This mapping is the join between the trade side (Comtrade, HS codes) and
# the supply side (FAOSTAT Food Balance, FBS item codes) of the risk model.
#
# Dairy maps to 2848 only: FAOSTAT also publishes "Milk - Excluding Butter"
# under item code 2948 with identical values (verified for Cameroon: both
# report 139,000 t of 2022 imports), so mapping both would double-count.
#
# Fish maps to four FBS groups (FAOSTAT splits fish by habitat - freshwater,
# demersal, pelagic, other marine); gold metrics sum them for HS 0303.
#
# Wheat flour (1101) rolls up into the same FBS item as wheat (2511) -
# FAOSTAT's "Wheat and products" already includes flour.
PRODUCTS = [
  # hs_code, product_name, food_group, fbs_item_codes
  ("1001", "Wheat", "cereals", [2511]),
  ("1101", "Wheat flour", "cereals", [2511]),
  ("1006", "Rice", "cereals", [2807]),
  ("1005", "Maize", "cereals", [2514]),
  ("1701", "Sugar", "sweeteners", [2542]),
  ("1511", "Palm oil", "vegetable_oils", [2577]),
  ("1507", "Soybean oil", "vegetable_oils", [2571]),
  ("0207", "Poultry meat", "animal_protein", [2734]),
  ("0402", "Dairy", "animal_protein", [2848]),
  ("0303", "Fish", "animal_protein", [2761, 2762, 2763, 2764]),
]

@dp.materialized_view(
          name = "cameroun_trade.gold.dim_product",
          comment = "Product dimension - one row per Comtrade HS code, the 10 target foods of the import-risk model. Hand-curated mapping to FAOSTAT FBS item codes (fbs_item_codes array) that links trade facts (HS codes) to supply facts (FBS items). Notes: dairy maps to FBS 2848 only because FAOSTAT duplicates the item under 2948 with identical values (double-mapping would double-count); fish maps to four FBS groups that gold metrics sum; wheat flour shares FBS 2511 with wheat (FAOSTAT's Wheat and products includes flour). food_group supports dashboard grouping. This is the master list of products scored in fact_product_risk."
          )

@dp.expect_or_drop("valid_hs_code", "hs_code RLIKE '^[0-9]{4}$'")
@dp.expect_or_drop("fbs_mapped", "SIZE(fbs_item_codes) > 0")

def dim_product():
  return spark.createDataFrame(
    PRODUCTS,
    T.StructType([
      T.StructField("hs_code", T.StringType(), False),
      T.StructField("product_name", T.StringType(), False),
      T.StructField("food_group", T.StringType(), False),
      T.StructField("fbs_item_codes", T.ArrayType(T.IntegerType()), False),
    ]),
  )