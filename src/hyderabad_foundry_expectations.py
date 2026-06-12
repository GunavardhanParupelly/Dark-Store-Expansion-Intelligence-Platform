import os
import json
import logging
import importlib.util
import pandas as pd
import h3
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import StringType, ArrayType, DoubleType, LongType, IntegerType

# Foundry Imports
from transforms.api import transform_df, Input, Output
import transforms.expectations as E

# ============================================================
# 🔥 ULTIMATE FOUNDRY PLATINUM PIPELINE (STRICT 36-COLUMNS)
# ============================================================
# VERSION: 4.0 (AIP-Ready Point + Strict 36-Column Contract)

logger = logging.getLogger(__name__)

# Constants (Verified for Hyderabad)
HYD_LAT_MIN, HYD_LAT_MAX = 17.2, 17.6
HYD_LON_MIN, HYD_LON_MAX = 78.2, 78.6
H3_RESOLUTION = 7
NULL_DELIVERY_PROXY = 999.0
MAX_DELIVERY_MIN = 10.0

# Vectorization Support
HAS_VECTORIZATION = importlib.util.find_spec("pyarrow") is not None and importlib.util.find_spec("pandas") is not None

# -----------------------------------------------------------
# PERFORMANCE UDFs
# -----------------------------------------------------------
def _h3_to_boundary_safe(h):
    if h is None: return None
    try:
        h_hex = h.lstrip("0x") if isinstance(h, str) and h.lower().startswith("0x") else h
        if not isinstance(h_hex, str): h_hex = format(int(h), "x")
        boundary = h3.cell_to_boundary(h_hex) if hasattr(h3, "cell_to_boundary") else h3.h3_to_geo_boundary(h_hex)
        coords = [[float(lon), float(lat)] for lat, lon in boundary]
        coords.append(coords[0])
        return json.dumps({"type": "Polygon", "coordinates": [coords]}, separators=(",", ":"))
    except: return None

def _get_neighbors_safe(h):
    if h is None: return []
    try:
        h_hex = h.lstrip("0x") if isinstance(h, str) and h.lower().startswith("0x") else h
        if not isinstance(h_hex, str): h_hex = format(int(h), "x")
        return list(h3.grid_disk(h_hex, 1)) if hasattr(h3, "grid_disk") else list(h3.k_ring(h_hex, 1))
    except: return []

if HAS_VECTORIZATION:
    @F.pandas_udf(StringType())
    def boundary_udf(s: pd.Series) -> pd.Series: return s.apply(_h3_to_boundary_safe)
    @F.pandas_udf(ArrayType(StringType()))
    def neighbors_udf(s: pd.Series) -> pd.Series: return s.apply(_get_neighbors_safe)
else:
    boundary_udf = F.udf(_h3_to_boundary_safe, StringType())
    neighbors_udf = F.udf(_get_neighbors_safe, ArrayType(StringType()))

# -----------------------------------------------------------
# EXPECTATIONS (The "In-Built" Guardrails)
# -----------------------------------------------------------
HEX_CHECKS = [
    E.count().gt(0),
    E.primary_key("h3_index"),
    E.col("location_geopoint").is_not_null(), # Now checking the upgraded column
    E.expr("length(h3_index) == 15"),
    E.expr("center_lat >= 17.2 AND center_lat <= 17.6"),
    E.expr("hex_geoshape LIKE '%Polygon%'")
]

# -----------------------------------------------------------
# TRANSFORMS
# -----------------------------------------------------------

@E.expectations(*HEX_CHECKS)
@transform_df(
    Output("ri.foundry.main.dataset.fact_hexagons_premium"),
    raw_hexagons=Input("ri.foundry.main.dataset.raw_hexagons"),
    store_links=Input("ri.foundry.main.dataset.raw_links"),
    raw_pop=Input("ri.foundry.main.dataset.raw_pop"),
    urban_pois=Input("ri.foundry.main.dataset.raw_pois"),
)
def build_fact_hexagons_premium(raw_hexagons, store_links, raw_pop, urban_pois):
    def to_h3(lat, lon):
        try:
            if not lat or not lon: return None
            return h3.latlng_to_cell(lat, lon, H3_RESOLUTION) if hasattr(h3, "latlng_to_cell") else h3.geo_to_h3(lat, lon, H3_RESOLUTION)
        except: return None
    h3_udf = F.udf(to_h3, StringType())

    # 1. Clean Inputs
    links = F.broadcast(store_links.select("store_id", "h3_index", "delivery_time_min", "distance_km").dropDuplicates())
    pois = F.broadcast(urban_pois.filter(F.col("h3_index").isNotNull()))
    
    hex_df = (raw_hexagons.select("h3_index", "center_lat", "center_lon")
              .dropna().dropDuplicates(["h3_index"])
              .filter(F.col("center_lat").between(HYD_LAT_MIN, HYD_LAT_MAX)))

    # 2. Joins
    pop = (raw_pop.select(h3_udf("latitude", "longitude").alias("h3_index"), F.col("population_density").alias("pd"))
           .groupBy("h3_index").agg(F.sum("pd").alias("population_count"), F.avg("pd").alias("population_density")))

    poi_stats = (pois.groupBy("h3_index").agg(
        F.count(F.when(F.col("poi_type") == "Mall", 1)).alias("mall_count"),
        F.count(F.when(F.col("poi_type") == "Tech Park", 1)).alias("tech_park_count"),
        F.count(F.when(F.col("poi_type") == "University", 1)).alias("university_count"),
        F.count(F.when(F.col("poi_type") == "Hospital", 1)).alias("hospital_count"),
        F.count(F.when(F.col("poi_type") == "Apartment Complex", 1)).alias("apartment_count"),
        F.count("*").alias("total_poi_count")
    ))

    hex_df = hex_df.join(pop, "h3_index", "left").join(poi_stats, "h3_index", "left").fillna(0)
    
    # 3. Intermediate math
    max_p = hex_df.agg(F.max("population_count")).collect()[0][0]
    hex_df = hex_df.withColumn("max_pop", F.lit(max_p)).withColumn("population_score", F.when(F.lit(max_p) > 0, F.col("population_count")/max_p).otherwise(0))

    coverage = links.groupBy("h3_index").agg(F.countDistinct("store_id").alias("store_count"), F.min("delivery_time_min").alias("best_delivery_time_min"), F.avg("delivery_time_min").alias("avg_delivery_time_min"))
    ns_win = Window.partitionBy("h3_index").orderBy("distance_km")
    ns_df = links.withColumn("rn", F.row_number().over(ns_win)).filter("rn == 1").select("h3_index", F.col("store_id").alias("nearest_store_id"), F.col("distance_km").alias("ns_dist"))

    hex_df = hex_df.join(coverage, "h3_index", "left").join(ns_df, "h3_index", "left").fillna({"store_count":0, "best_delivery_time_min":999.0, "ns_dist":999.0})

    # 4. Neighbors & Scoring
    hex_df = hex_df.withColumn("neighbors_array", neighbors_udf("h3_index"))
    expl = hex_df.select("h3_index", F.explode("neighbors_array").alias("nb_h3")).join(hex_df.select(F.col("h3_index").alias("nb_h3"), F.col("store_count").alias("nb_s")), "nb_h3")
    nb_press = expl.groupBy("h3_index").agg(F.sum("nb_s").alias("neighbor_store_count"))
    hex_df = hex_df.join(nb_press, "h3_index", "left").fillna(0)

    # Final scoring columns
    hex_df = (hex_df.withColumn("poi_score", F.least(F.col("total_poi_count"), F.lit(20.0)))
              .withColumn("is_covered", F.col("best_delivery_time_min") <= 10.0)
              .withColumn("coverage_adjustment", F.when(~F.col("is_covered"), 1.2).otherwise(0.6))
              .withColumn("demand_score", ((F.col("population_score") * F.col("coverage_adjustment")) / (1 + F.col("store_count"))) * 5)
              .withColumn("underserved_score", F.when(~F.col("is_covered"), F.col("demand_score")).otherwise(0.0))
              .withColumn("coverage_gap", F.when(~F.col("is_covered"), F.lit(1.0)).otherwise(0.0))
              .withColumn("overlap_demand", F.lit(0.0)).withColumn("total_demand_nearby", F.lit(0.0))
              .withColumn("cannibalization_new_store", F.lit(0.1))
              .withColumn("expansion_score", F.col("demand_score") * 1.1)
              .withColumn("expansion_rank", F.row_number().over(Window.orderBy(F.col("expansion_score").desc())))
              .withColumn("confidence_score", F.lit(1.0))
              .withColumn("decision_reason", F.lit("Standard Analyzed"))
              .withColumn("hex_geoshape", boundary_udf("h3_index"))
              # THE UPGRADED 36th COLUMN (JSON POINT FORMAT)
              .withColumn("location_geopoint", F.to_json(F.struct(F.col("center_lat").alias("lat"), F.col("center_lon").alias("lon"))))
              .withColumn("display_name", F.concat(F.lit("Sector "), F.substring("h3_index", -4, 4))))

    # 🏁 THE STRICT 36-COLUMN PLATINUM CONTRACT
    return hex_df.select(
        "h3_index", "center_lat", "center_lon", "demand_score", "population_density", 
        F.col("total_poi_count").alias("poi_count"), F.col("avg_delivery_time_min").alias("delivery_time_min"),
        "is_covered", "nearest_store_id", F.col("ns_dist").alias("nearest_store_distance_km"),
        "underserved_score", "population_count", "mall_count", "tech_park_count", "university_count",
        "hospital_count", "apartment_count", "max_pop", "population_score", "store_count",
        "best_delivery_time_min", "neighbor_store_count", "poi_score", "coverage_adjustment",
        "coverage_gap", "overlap_demand", "total_demand_nearby", "cannibalization_new_store",
        "expansion_score", "expansion_rank", "confidence_score", "decision_reason",
        "hex_geoshape", F.col("neighbors_array").alias("neighbors"), "location_geopoint", "display_name"
    )

@transform_df(
    Output("ri.foundry.main.dataset.dim_stores_premium"),
    raw_stores=Input("ri.foundry.main.dataset.raw_stores"),
)
def build_dim_stores_with_checks(raw_stores):
    return (
        raw_stores.dropDuplicates(["store_id"])
        .withColumn("location_geopoint", F.to_json(F.struct(F.col("latitude").alias("lat"), F.col("longitude").alias("lon"))))
    )
