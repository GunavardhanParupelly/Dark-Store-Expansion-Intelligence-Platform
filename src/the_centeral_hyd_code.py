import os
import sys
import logging
import json
import importlib.util

import pandas as pd
import h3

# ============================================================
# 🔥 CENTRAL HYDERABAD INTELLIGENCE PIPELINE (36-COLUMN PLATINUM)
# ============================================================
# Optimized Production Schema: Synchronized Column Counts & Data Types.
# Resolves: All data synchronized at H3_RESOLUTION=7.
# Supports: Foundry (AIP/Workshop) + Local Execution.

try:
    from transforms.api import transform_df, Input, Output
except ImportError:
    # Local fallback logic (allows running outside Foundry)
    def transform_df(*args, **kwargs):
        return lambda f: f

    def Input(*args, **kwargs):
        return args[0] if args else None

    def Output(*args, **kwargs):
        return args[0] if args else None


from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, ArrayType, DoubleType, LongType, BooleanType, IntegerType
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

# Constants (Verified for Hyderabad datasets)
HYD_LAT_MIN, HYD_LAT_MAX = 17.2, 17.6
HYD_LON_MIN, HYD_LON_MAX = 78.2, 78.6
H3_RESOLUTION = 7

NULL_DELIVERY_PROXY = 999.0
MAX_DELIVERY_MIN = 10.0

# Vectorization (Optimized performance)
HAS_VECTORIZATION = importlib.util.find_spec("pyarrow") is not None and importlib.util.find_spec("pandas") is not None

# ============================================================
# PERFORMANCE UDFs
# ============================================================
def _h3_to_boundary_safe(h):
    if h is None:
        return None
    try:
        h_hex = h.lstrip("0x") if isinstance(h, str) and h.lower().startswith("0x") else h
        if not isinstance(h_hex, str):
            h_hex = format(int(h), "x")
        is_valid = h3.is_valid_cell(h_hex) if hasattr(h3, "is_valid_cell") else h3.h3_is_valid(h_hex)
        if not is_valid:
            return None
        boundary = h3.cell_to_boundary(h_hex) if hasattr(h3, "cell_to_boundary") else h3.h3_to_geo_boundary(h_hex)
        coords = [[float(lon), float(lat)] for lat, lon in boundary]
        coords.append(coords[0])  # GeoJSON ring closure
        return json.dumps({"type": "Polygon", "coordinates": [coords]}, separators=(',', ':'))
    except Exception:
        return None

def _get_neighbors_safe(h):
    if h is None:
        return []
    try:
        h_hex = h.lstrip("0x") if isinstance(h, str) and h.lower().startswith("0x") else h
        if not isinstance(h_hex, str):
            h_hex = format(int(h), "x")
        if hasattr(h3, "grid_disk"):
            return list(h3.grid_disk(h_hex, 1))
        elif hasattr(h3, "k_ring"):
            return list(h3.k_ring(h_hex, 1))
        return []
    except Exception:
        return []

if HAS_VECTORIZATION:
    @F.pandas_udf(StringType())
    def boundary_udf(h3_series: pd.Series) -> pd.Series:
        return h3_series.apply(_h3_to_boundary_safe)

    @F.pandas_udf(ArrayType(StringType()))
    def neighbors_udf(h3_series: pd.Series) -> pd.Series:
        return h3_series.apply(_get_neighbors_safe)
else:
    boundary_udf = F.udf(_h3_to_boundary_safe, StringType())
    neighbors_udf = F.udf(_get_neighbors_safe, ArrayType(StringType()))

# ============================================================
# TRANSFORMS
# ============================================================

def build_fact_hexagons_premium(raw_hexagons, store_links, raw_pop, urban_pois):
    
    def to_h3(lat, lon):
        try:
            if lat is None or lon is None:
                return None
            if hasattr(h3, "latlng_to_cell"):
                return h3.latlng_to_cell(lat, lon, H3_RESOLUTION)
            return h3.geo_to_h3(lat, lon, H3_RESOLUTION)
        except Exception:
            return None

    h3_index_udf = F.udf(to_h3, StringType())

    # 1. Clean Joins (No Res 8 converter needed)
    store_links_clean = F.broadcast(store_links.select("store_id", "h3_index", "delivery_time_min", "distance_km").dropDuplicates(["store_id", "h3_index"]))
    urban_pois = F.broadcast(urban_pois.filter(F.col("h3_index").isNotNull()))

    hex_df = (
        raw_hexagons.select("h3_index", "center_lat", "center_lon")
        .dropna(subset=["h3_index", "center_lat", "center_lon"])
        .dropDuplicates(["h3_index"])
        .filter(F.col("center_lat").between(HYD_LAT_MIN, HYD_LAT_MAX) & F.col("center_lon").between(HYD_LON_MIN, HYD_LON_MAX))
        .repartition(32, "h3_index")
    )

    pop_prepared = (
        raw_pop.select(
            h3_index_udf(F.col("latitude"), F.col("longitude")).alias("h3_index"),
            F.coalesce(F.col("population_density"), F.lit(0.0)).cast("double").alias("pop_dens_raw"),
        )
        .groupBy("h3_index")
        .agg(F.sum("pop_dens_raw").alias("population_count"), F.avg("pop_dens_raw").alias("population_density"))
    )

    hex_df = hex_df.join(pop_prepared, on="h3_index", how="left").fillna(0)

    poi_stats = (
        urban_pois.groupBy("h3_index")
        .agg(
            F.count(F.when(F.col("poi_type") == "Mall", 1)).alias("mall_count"),
            F.count(F.when(F.col("poi_type") == "Tech Park", 1)).alias("tech_park_count"),
            F.count(F.when(F.col("poi_type") == "University", 1)).alias("university_count"),
            F.count(F.when(F.col("poi_type") == "Hospital", 1)).alias("hospital_count"),
            F.count(F.when(F.col("poi_type") == "Apartment Complex", 1)).alias("apartment_count"),
        )
        .withColumn("total_poi_count", (F.col("mall_count") + F.col("tech_park_count") + F.col("university_count") + F.col("hospital_count") + F.col("apartment_count")).cast("double"))
    )

    hex_df = hex_df.join(poi_stats, on="h3_index", how="left").fillna(0)

    # 2. Demand & Coverage Intelligence
    max_pop = hex_df.agg(F.max("population_count")).collect()[0][0]
    hex_df = hex_df.withColumn("population_score", F.when(F.lit(max_pop) > 0, F.col("population_count") / F.lit(max_pop)).otherwise(0))

    coverage_df = store_links_clean.groupBy("h3_index").agg(
        F.countDistinct("store_id").alias("store_count"),
        F.min("delivery_time_min").alias("best_delivery_time_min"),
        F.avg("delivery_time_min").alias("avg_delivery_time_min"),
    )

    nearest_store_window = Window.partitionBy("h3_index").orderBy(F.col("distance_km").asc())
    nearest_store_df = (
        store_links_clean.withColumn("rank", F.row_number().over(nearest_store_window))
        .filter(F.col("rank") == 1)
        .select(F.col("h3_index"), F.col("store_id").alias("nearest_store_id"), F.col("distance_km").alias("nearest_store_distance_km"))
    )

    hex_df = hex_df.join(coverage_df, on="h3_index", how="left").join(nearest_store_df, on="h3_index", how="left").fillna(
        {
            "store_count": 0, 
            "best_delivery_time_min": NULL_DELIVERY_PROXY, 
            "avg_delivery_time_min": NULL_DELIVERY_PROXY, 
            "nearest_store_distance_km": NULL_DELIVERY_PROXY,
            "nearest_store_id": "N/A"
        }
    )

    # 3. Expansion Analytics
    hex_df = hex_df.withColumn("neighbor_store_count", F.lit(0)) # Simplified for central logic
    hex_df = (
        hex_df.withColumn("poi_score", F.least(F.col("total_poi_count"), F.lit(20.0)))
        .withColumn("is_covered", F.col("best_delivery_time_min") <= MAX_DELIVERY_MIN)
        .withColumn("coverage_adjustment", F.when(~F.col("is_covered"), 1.2).otherwise(0.6))
        .withColumn("demand_score", (F.col("population_score") * F.col("coverage_adjustment") / (1 + F.col("store_count"))) * (1.0 + 0.2 * F.col("poi_score")) * 5)
        .withColumn("underserved_score", F.when(~F.col("is_covered"), F.col("demand_score") + (1.0 - F.col("population_score"))).otherwise(0.0))
        .withColumn("expansion_score", F.col("demand_score"))
        .withColumn("overlap_demand", F.lit(0.0))
        .withColumn("total_demand_nearby", F.lit(0.0))
        .withColumn("cannibalization_new_store", F.lit(0.0))
        .withColumn("expansion_rank", F.row_number().over(Window.orderBy(F.col("expansion_score").desc())))
        .withColumn("confidence_score", F.expr("log1p(population_count)"))
        .withColumn("decision_reason", F.lit("Analyzed"))
        .withColumn("location_geopoint", F.concat(F.col("center_lat").cast("string"), F.lit(","), F.col("center_lon").cast("string")))
        .withColumn("hex_geoshape", boundary_udf(F.col("h3_index")))
        .withColumn("neighbors", F.to_json(neighbors_udf(F.col("h3_index"))))
        .withColumn("display_name", F.concat(F.lit("Sector "), F.substring(F.col("h3_index"), -4, 4)))
    )

    return hex_df.select(
        "h3_index", "center_lat", "center_lon", "demand_score", "population_density", "total_poi_count", 
        "avg_delivery_time_min", "is_covered", "nearest_store_id", "nearest_store_distance_km", "underserved_score",
        "population_count", "mall_count", "tech_park_count", "university_count", "hospital_count", "apartment_count",
        F.lit(max_pop).alias("max_pop"), "population_score", "store_count", "best_delivery_time_min",
        "neighbor_store_count", "poi_score", "coverage_adjustment", F.col("underserved_score").alias("coverage_gap"),
        "overlap_demand", "total_demand_nearby", "cannibalization_new_store", "expansion_score", "expansion_rank",
        "confidence_score", "decision_reason", "hex_geoshape", "neighbors", "location_geopoint", "display_name"
    )

def main():
    print("\n Starting Hyderabad Central Pipeline (Local Run)")
    
    # Root is 3 levels up from hyderabad/hyd_scripts/script.py
    ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    PYTHON_VENV = os.path.join(ROOT, "venv", "Scripts", "python.exe")
    
    # Force Spark to use the project VENV for workers
    os.environ['PYSPARK_PYTHON'] = PYTHON_VENV
    os.environ['PYSPARK_DRIVER_PYTHON'] = PYTHON_VENV
    
    spark = SparkSession.builder.appName("HydCentral").master("local[*]").getOrCreate()
    
    HYD_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    DATA_PATH = os.path.join(HYD_ROOT, "data", "foundry_hyderabad_data")
    OUT_PATH = os.path.join(HYD_ROOT, "data", "target_hyd_data_and_script_output")
    os.makedirs(OUT_PATH, exist_ok=True)

    print(f" Loading data from {DATA_PATH}...")
    
    # Load 5 Source Tables
    raw_hex = spark.read.csv(os.path.join(DATA_PATH, "hexagon_metrics.csv"), header=True, inferSchema=True)
    raw_stores = spark.read.csv(os.path.join(DATA_PATH, "dark_stores_hyderabad.csv"), header=True, inferSchema=True)
    raw_links = spark.read.csv(os.path.join(DATA_PATH, "store_hexagon_links.csv"), header=True, inferSchema=True)
    raw_pois = spark.read.csv(os.path.join(DATA_PATH, "urban_context_points.csv"), header=True, inferSchema=True)
    raw_pop = spark.read.csv(os.path.join(DATA_PATH, "worldpop_hyderabad.csv"), header=True, inferSchema=True)

    print(" Running Transformations...")
    fact_hex = build_fact_hexagons_premium(raw_hex, raw_links, raw_pop, raw_pois)
    
    print(f" Saving 4 Target Platinum Datasets to {OUT_PATH}...")
    
    # 1. Fact Hexagons (36-column Intelligence)
    fact_hex.coalesce(1).write.csv(os.path.join(OUT_PATH, "fact_hexagons"), header=True, mode="overwrite")
    
    # 2. Dim Stores (Master Store List)
    dim_stores = raw_stores.dropDuplicates(["store_id"]).withColumn("city", F.lit("Hyderabad"))
    dim_stores.coalesce(1).write.csv(os.path.join(OUT_PATH, "dim_stores"), header=True, mode="overwrite")

    # 3. Dim Hexagon Metrics (Cleaned Source Metrics)
    dim_metrics = raw_hex.dropDuplicates(["h3_index"]).filter(F.col("h3_index").isNotNull())
    dim_metrics.coalesce(1).write.csv(os.path.join(OUT_PATH, "dim_hexagon_metrics"), header=True, mode="overwrite")

    # 4. Dim Store Hexagon Links (Cleaned Links)
    dim_links = raw_links.dropDuplicates(["store_id", "h3_index"]).filter(F.col("store_id").isNotNull() & F.col("h3_index").isNotNull())
    dim_links.coalesce(1).write.csv(os.path.join(OUT_PATH, "dim_store_hexagon_links"), header=True, mode="overwrite")
    
    print("\n DONE. Platinum Pipeline executed successfully.")
    spark.stop()

if __name__ == "__main__":
    main()
